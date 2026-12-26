import type { PoolClient } from 'pg';
import { config } from './config.js';
import type { Database } from './database.js';
import type { OrderEvent } from './pipeline.js';

export interface Publisher {
  send(record: { topic: string; messages: { key: string; value: string }[] }): Promise<unknown>;
}

export async function enqueue(
  tx: PoolClient,
  service: string,
  topic: string,
  event: OrderEvent,
): Promise<void> {
  await tx.query('INSERT INTO outbox (service, topic, payload) VALUES ($1, $2, $3)', [
    service,
    topic,
    event,
  ]);
}

/**
 * Publishes what `service` has written to its outbox. A crash between the send
 * and the commit publishes the row again: at-least-once, never zero times.
 */
export class OutboxRelay {
  private timer?: NodeJS.Timeout;
  private running: Promise<unknown> = Promise.resolve();
  private stopped = false;

  constructor(
    private readonly db: Database,
    private readonly publisher: Publisher,
    private readonly service: string,
  ) {}

  start(): void {
    const tick = async () => {
      this.running = this.publishPending().catch((error: Error) =>
        console.error(`[${this.service}] outbox will retry:`, error.message),
      );
      await this.running;
      if (!this.stopped) this.timer = setTimeout(tick, config.outboxIntervalMs);
    };
    void tick();
  }

  async stop(): Promise<void> {
    this.stopped = true;
    clearTimeout(this.timer);
    await this.running;
  }

  async publishPending(limit = 50): Promise<number> {
    return this.db.transaction(async (tx) => {
      const { rows } = await tx.query<{ seq: string; topic: string; payload: OrderEvent }>(
        `SELECT seq, topic, payload FROM outbox
          WHERE service = $1 AND published_at IS NULL
          ORDER BY seq LIMIT $2 FOR UPDATE SKIP LOCKED`,
        [this.service, limit],
      );
      if (rows.length === 0) return 0;

      const byTopic = Map.groupBy(rows, (row) => row.topic);
      for (const [topic, group] of byTopic) {
        await this.publisher.send({
          topic,
          messages: group.map(({ payload }) => ({
            key: payload.orderId,
            value: JSON.stringify(payload),
          })),
        });
      }
      await tx.query('UPDATE outbox SET published_at = now() WHERE seq = ANY($1)', [
        rows.map((row) => row.seq),
      ]);
      return rows.length;
    });
  }
}
