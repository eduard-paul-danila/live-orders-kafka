import 'reflect-metadata';
import { setTimeout as sleep } from 'node:timers/promises';
import {
  Inject,
  Injectable,
  Module,
  type BeforeApplicationShutdown,
  type OnApplicationBootstrap,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { config } from './config.js';
import { Database } from './database.js';
import { createConsumer, createKafka, createProducer } from './kafka.js';
import { OutboxRelay } from './outbox.js';
import { isWorker, PARTITIONS, PIPELINE, type OrderEvent, type WorkerName } from './pipeline.js';
import { StepHandler } from './step-handler.js';

const SERVICE = Symbol('SERVICE');

@Injectable()
class Worker implements OnApplicationBootstrap, BeforeApplicationShutdown {
  private readonly producer: KafkaJS.Producer;
  private readonly consumer: KafkaJS.Consumer;
  private readonly handler: StepHandler;
  private readonly relay: OutboxRelay;

  constructor(
    @Inject(Database) db: Database,
    @Inject(SERVICE) private readonly service: WorkerName,
  ) {
    const kafka = createKafka(service);
    this.producer = createProducer(kafka);
    this.consumer = createConsumer(kafka, service);
    this.handler = new StepHandler(db, service);
    this.relay = new OutboxRelay(db, this.producer, service);
  }

  async onApplicationBootstrap(): Promise<void> {
    await this.producer.connect();
    this.relay.start();
    await this.consumer.connect();
    await this.consumer.subscribe({ topics: [PIPELINE[this.service].consumes] });
    await this.consumer.run({
      partitionsConsumedConcurrently: PARTITIONS,
      eachMessage: async ({ message }) => {
        const event = JSON.parse(message.value!.toString()) as OrderEvent;
        await sleep(config.workMs);
        // If this throws, the offset is not committed and Kafka delivers the event again.
        const result = await this.handler.handle(event);
        console.log(`[${this.service}] order #${event.number}: ${result}`);
      },
    });
  }

  /** Graceful stop: finish the order in hand, commit offsets, then leave. */
  async beforeApplicationShutdown(): Promise<void> {
    await this.consumer.disconnect();
    await this.relay.stop();
    await this.producer.disconnect();
  }
}

const service = process.env.SERVICE ?? '';
if (!isWorker(service)) throw new Error(`SERVICE must be a pipeline step, got "${service}"`);

@Module({ providers: [Database, Worker, { provide: SERVICE, useValue: service }] })
class WorkerModule {}

const app = await NestFactory.createApplicationContext(WorkerModule, { logger: ['error', 'warn'] });
app.enableShutdownHooks();
console.log(`[${service}] ready`);
process.send?.('ready');
