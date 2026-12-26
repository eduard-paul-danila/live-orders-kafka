import {
  Inject,
  Injectable,
  type BeforeApplicationShutdown,
  type OnApplicationBootstrap,
} from '@nestjs/common';
import confluent, { type KafkaJS } from '@confluentinc/kafka-javascript';
import { Subject } from 'rxjs';
import { config } from './config.js';
import { Database } from './database.js';
import { createConsumer, createKafka, createProducer, ensureTopics } from './kafka.js';
import { OrdersService, type Order, type Totals } from './orders.service.js';
import { OutboxRelay } from './outbox.js';
import { PARTITIONS, PIPELINE, statusForTopic, TOPICS, WORKERS, type OrderEvent } from './pipeline.js';

const { IsolationLevel } = confluent.KafkaJS;

export interface Stats {
  totals: Totals;
  /** Messages each service still has to read from Kafka. */
  lag: Record<string, number> | null;
  /** Null when the supervisor cannot be reached. */
  services: Record<string, string> | null;
}

export type LiveMessage = { type: 'order'; data: Order } | { type: 'stats'; data: Stats };

/** Follows every topic, keeps the order status up to date and feeds the page. */
@Injectable()
export class LiveService implements OnApplicationBootstrap, BeforeApplicationShutdown {
  readonly messages = new Subject<LiveMessage>();
  private readonly kafka = createKafka('api');
  private readonly producer = createProducer(this.kafka);
  private readonly consumer = createConsumer(this.kafka, 'order-view');
  private readonly admin: KafkaJS.Admin = this.kafka.admin();
  // Never subscribed, so they do not join the groups; they only read committed offsets.
  // (admin.fetchOffsets can crash the process while Kafka has no group coordinator.)
  private readonly offsetReaders = new Map(
    WORKERS.map((w) => [w, this.kafka.consumer({ kafkaJS: { groupId: w } })] as const),
  );
  private readonly relay: OutboxRelay;
  private statsTimer?: NodeJS.Timeout;
  private stopped = false;

  constructor(
    @Inject(Database) db: Database,
    @Inject(OrdersService) private readonly orders: OrdersService,
  ) {
    this.relay = new OutboxRelay(db, this.producer, 'api');
  }

  async onApplicationBootstrap(): Promise<void> {
    await ensureTopics(this.kafka);
    await Promise.all([
      this.producer.connect(),
      this.admin.connect(),
      this.consumer.connect(),
      ...[...this.offsetReaders.values()].map((reader) => reader.connect()),
    ]);
    this.relay.start();
    await this.consumer.subscribe({ topics: TOPICS });
    await this.consumer.run({
      eachMessage: async ({ topic, message }) => {
        const event = JSON.parse(message.value!.toString()) as OrderEvent;
        const status = statusForTopic(topic);
        await this.orders.advance(event, status);
        const { orderId: id, number, item, amountCents } = event;
        this.messages.next({ type: 'order', data: { id, number, item, amountCents, status } });
      },
    });
    void this.publishStats();
  }

  async sendDuplicates(count: number): Promise<number> {
    const events = await this.orders.latestPublished(count);
    for (const { topic, payload } of events) {
      await this.producer.send({
        topic,
        messages: [{ key: payload.orderId, value: JSON.stringify(payload) }],
      });
    }
    return events.length;
  }

  async stats(): Promise<Stats> {
    const [totals, lag, services] = await Promise.all([
      this.orders.totals(),
      this.lag().catch(() => null),
      fetch(`${config.supervisorUrl}/services`, { signal: AbortSignal.timeout(1000) })
        .then((res) => res.json() as Promise<Record<string, string>>)
        .catch(() => null),
    ]);
    return { totals, lag, services };
  }

  private async publishStats(): Promise<void> {
    try {
      this.messages.next({ type: 'stats', data: await this.stats() });
    } catch (error) {
      console.error('[api] stats failed:', (error as Error).message);
    }
    if (!this.stopped) this.statsTimer = setTimeout(() => void this.publishStats(), 500);
  }

  private async lag(): Promise<Record<string, number>> {
    const entries = await Promise.all(
      WORKERS.map(async (worker) => {
        const topic = PIPELINE[worker].consumes;
        const partitions = Array.from({ length: PARTITIONS }, (_, partition) => ({ topic, partition }));
        const [ends, committed] = await Promise.all([
          this.admin.fetchTopicOffsets(topic, { timeout: 1500, isolationLevel: IsolationLevel.READ_COMMITTED }),
          this.offsetReaders.get(worker)!.committed(partitions, 1500),
        ]);
        const offsets = new Map(committed.map((p) => [p.partition, Number(p.offset)]));
        const lag = ends.reduce((sum, end) => {
          const read = offsets.get(end.partition) ?? NaN;
          // No committed offset yet: everything in the partition is still unread.
          return sum + Number(end.high) - (read >= 0 ? read : Number(end.low));
        }, 0);
        return [worker, lag] as const;
      }),
    );
    return Object.fromEntries(entries);
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.stopped = true;
    clearTimeout(this.statsTimer);
    this.messages.complete();
    await this.consumer.disconnect();
    await this.relay.stop();
    await Promise.all(
      [this.producer, this.admin, ...this.offsetReaders.values()].map((client) => client.disconnect()),
    );
  }
}
