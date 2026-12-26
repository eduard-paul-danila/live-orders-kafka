import './setup.js';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, before, beforeEach, test } from 'node:test';
import { Database } from '../src/database.js';
import { OrdersService } from '../src/orders.service.js';
import { OutboxRelay, type Publisher } from '../src/outbox.js';
import type { OrderEvent } from '../src/pipeline.js';
import { StepHandler } from '../src/step-handler.js';

const db = new Database();
const orders = new OrdersService(db);

class FakeKafka implements Publisher {
  readonly sent: OrderEvent[] = [];
  down = false;

  async send(record: { messages: { value: string }[] }): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, 20));
    if (this.down) throw new Error('broker is down');
    this.sent.push(...record.messages.map((m) => JSON.parse(m.value) as OrderEvent));
  }
}

const count = async (table: string, where = 'true') =>
  Number((await db.pool.query(`SELECT count(*) FROM ${table} WHERE ${where}`)).rows[0].count);

const event = (): OrderEvent => ({
  eventId: randomUUID(),
  orderId: randomUUID(),
  number: 1,
  item: 'Notebook',
  amountCents: 890,
});

before(() => db.migrate());
beforeEach(() =>
  db.pool.query('TRUNCATE orders, outbox, processed_events, effects, skipped_duplicates'),
);
after(() => db.onApplicationShutdown());

test('an order and its event are saved together', async () => {
  await orders.place(3);
  assert.equal(await count('orders'), 3);
  assert.equal(await count('outbox', 'published_at IS NULL'), 3);
});

test('ten deliveries of one event at the same time have one effect', async () => {
  const handler = new StepHandler(db, 'payment');
  const paid = event();
  const results = await Promise.all(Array.from({ length: 10 }, () => handler.handle(paid)));

  assert.equal(results.filter((r) => r === 'processed').length, 1);
  assert.equal(await count('effects'), 1);
  assert.equal(await count('outbox'), 1);
  assert.equal(await count('skipped_duplicates'), 9);
});

test('a step that fails halfway leaves nothing behind and can be retried', async () => {
  const handler = new StepHandler(db, 'payment');
  const paid = event();
  await db.pool.query('ALTER TABLE outbox ADD CONSTRAINT broken CHECK (false) NOT VALID');
  try {
    await assert.rejects(handler.handle(paid));
  } finally {
    await db.pool.query('ALTER TABLE outbox DROP CONSTRAINT broken');
  }
  assert.equal(await count('processed_events'), 0);
  assert.equal(await count('effects'), 0);

  assert.equal(await handler.handle(paid), 'processed');
});

test('events wait in the outbox while Kafka is down, then go out in order', async () => {
  const kafka = new FakeKafka();
  const relay = new OutboxRelay(db, kafka, 'api');
  const placed = await orders.place(3);

  kafka.down = true;
  await assert.rejects(relay.publishPending());
  assert.equal(await count('outbox', 'published_at IS NULL'), 3);

  kafka.down = false;
  assert.equal(await relay.publishPending(), 3);
  assert.deepEqual(
    kafka.sent.map((e) => e.number),
    placed.map((o) => o.number),
  );
  assert.equal(await relay.publishPending(), 0);
});

test('two relays running at once do not publish the same event twice', async () => {
  const kafka = new FakeKafka();
  await orders.place(10);
  const relays = [new OutboxRelay(db, kafka, 'api'), new OutboxRelay(db, kafka, 'api')];
  await Promise.all(relays.map((relay) => relay.publishPending()));

  assert.equal(new Set(kafka.sent.map((e) => e.eventId)).size, kafka.sent.length);
  assert.equal(kafka.sent.length, 10);
});

test('pruning removes old shipped orders with their history and keeps the rest', async () => {
  const relay = new OutboxRelay(db, new FakeKafka(), 'api');
  const [old, open, recent] = await orders.place(3);
  await relay.publishPending();
  const handler = new StepHandler(db, 'payment');
  for (const { payload } of await orders.latestPublished(3)) await handler.handle(payload);
  await db.pool.query("UPDATE orders SET status = 'shipped' WHERE id = ANY($1)", [[old.id, recent.id]]);
  await db.pool.query("UPDATE orders SET placed_at = now() - interval '7 hours' WHERE id = ANY($1)", [
    [old.id, open.id],
  ]);

  await orders.prune(6);
  assert.deepEqual((await orders.snapshot()).map((o) => o.id).sort(), [open.id, recent.id].sort());
  assert.equal(await count('effects'), 2);
  assert.equal(await count('processed_events'), 2);
});

test('a late event does not move an order backwards', async () => {
  const [order] = await orders.place(1);
  const e = { ...event(), orderId: order.id };
  await orders.advance(e, 'shipped');
  await orders.advance(e, 'paid');
  assert.equal((await orders.snapshot())[0].status, 'shipped');
});
