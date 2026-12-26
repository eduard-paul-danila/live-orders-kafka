import { randomUUID } from 'node:crypto';
import { Inject, Injectable } from '@nestjs/common';
import { Database } from './database.js';
import { enqueue } from './outbox.js';
import { PLACED_TOPIC, STATUSES, type OrderEvent, type OrderStatus } from './pipeline.js';

export interface Order {
  id: string;
  number: number;
  item: string;
  amountCents: number;
  status: OrderStatus;
}

export interface Totals {
  placed: number;
  shipped: number;
  doubleEffects: number;
  duplicatesSkipped: number;
  /** Events saved in PostgreSQL but not yet in Kafka. */
  outboxPending: number;
}

const CATALOG = [
  { item: 'Desk lamp', amountCents: 3490 },
  { item: 'Notebook', amountCents: 890 },
  { item: 'Backpack', amountCents: 5990 },
  { item: 'Water bottle', amountCents: 1950 },
  { item: 'Headphones', amountCents: 7900 },
  { item: 'Coffee mug', amountCents: 1200 },
];

@Injectable()
export class OrdersService {
  constructor(@Inject(Database) private readonly db: Database) {}

  /** Saves the orders and their events together, so neither exists without the other. */
  async place(count: number): Promise<Order[]> {
    return this.db.transaction(async (tx) => {
      const orders: Order[] = [];
      for (let i = 0; i < count; i++) {
        const product = CATALOG[Math.floor(Math.random() * CATALOG.length)];
        const id = randomUUID();
        const { rows } = await tx.query<{ number: string }>(
          'INSERT INTO orders (id, item, amount_cents) VALUES ($1, $2, $3) RETURNING number',
          [id, product.item, product.amountCents],
        );
        const number = Number(rows[0].number);
        await enqueue(tx, 'api', PLACED_TOPIC, {
          eventId: randomUUID(),
          orderId: id,
          number,
          ...product,
        });
        orders.push({ id, number, ...product, status: 'placed' });
      }
      return orders;
    });
  }

  /** Every unfinished order (up to a sane limit) plus the latest shipped ones. */
  async snapshot(): Promise<Order[]> {
    const { rows } = await this.db.pool.query(
      `(SELECT * FROM orders WHERE status <> 'shipped' ORDER BY number LIMIT 500)
       UNION ALL
       (SELECT * FROM orders WHERE status = 'shipped' ORDER BY number DESC LIMIT 60)`,
    );
    return rows.map((row) => ({
      id: row.id,
      number: Number(row.number),
      item: row.item,
      amountCents: row.amount_cents,
      status: row.status,
    }));
  }

  /** Only moves forward, so late or repeated events cannot push an order back. */
  async advance(event: OrderEvent, status: OrderStatus): Promise<void> {
    const earlier = STATUSES.slice(0, STATUSES.indexOf(status));
    await this.db.pool.query('UPDATE orders SET status = $2 WHERE id = $1 AND status = ANY($3)', [
      event.orderId,
      status,
      earlier,
    ]);
  }

  async totals(): Promise<Totals> {
    const { rows } = await this.db.pool.query(
      `SELECT (SELECT count(*) FROM orders)::int AS placed,
              (SELECT count(*) FROM orders WHERE status = 'shipped')::int AS shipped,
              (SELECT count(*) - count(DISTINCT (service, order_id)) FROM effects)::int AS "doubleEffects",
              (SELECT count(*) FROM skipped_duplicates)::int AS "duplicatesSkipped",
              (SELECT count(*) FROM outbox WHERE published_at IS NULL)::int AS "outboxPending"`,
    );
    return rows[0];
  }

  async openCount(): Promise<number> {
    const { rows } = await this.db.pool.query(
      "SELECT count(*)::int AS open FROM orders WHERE status <> 'shipped'",
    );
    return rows[0].open;
  }

  /**
   * Deletes shipped orders older than `hours`, with everything recorded about them.
   * Keep it longer than Kafka's own retention: once the ids of handled events are
   * gone, a redelivered event would be handled again.
   */
  async prune(hours: number): Promise<void> {
    await this.db.pool.query(
      `WITH old AS (
         DELETE FROM orders
          WHERE status = 'shipped' AND placed_at < now() - make_interval(hours => $1) RETURNING id
       ), old_effects AS (
         DELETE FROM effects USING old WHERE order_id = old.id
       ), old_events AS (
         DELETE FROM outbox USING old WHERE payload->>'orderId' = old.id::text
         RETURNING (payload->>'eventId')::uuid AS id
       ), old_skips AS (
         DELETE FROM skipped_duplicates USING old_events WHERE event_id = old_events.id
       )
       DELETE FROM processed_events USING old_events WHERE event_id = old_events.id`,
      [hours],
    );
  }

  /** Real events that were already published, used to send Kafka duplicates on demand. */
  async latestPublished(limit: number): Promise<{ topic: string; payload: OrderEvent }[]> {
    const { rows } = await this.db.pool.query(
      `SELECT topic, payload FROM outbox
        WHERE service = 'api' AND published_at IS NOT NULL ORDER BY seq DESC LIMIT $1`,
      [limit],
    );
    return rows;
  }
}
