import { Injectable, type OnApplicationShutdown } from '@nestjs/common';
import pg from 'pg';
import { config } from './config.js';

const SCHEMA = `
CREATE TABLE IF NOT EXISTS orders (
  id           uuid PRIMARY KEY,
  number       bigserial UNIQUE,
  item         text NOT NULL,
  amount_cents integer NOT NULL CHECK (amount_cents > 0),
  status       text NOT NULL DEFAULT 'placed',
  placed_at    timestamptz NOT NULL DEFAULT now()
);

-- Messages waiting to be published. Written in the same transaction as the
-- change they announce; each service publishes only its own.
CREATE TABLE IF NOT EXISTS outbox (
  seq          bigserial PRIMARY KEY,
  service      text NOT NULL,
  topic        text NOT NULL,
  payload      jsonb NOT NULL,
  published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (service, seq) WHERE published_at IS NULL;

-- One row per event a service has handled. The primary key is the deduplication.
CREATE TABLE IF NOT EXISTS processed_events (
  service      text NOT NULL,
  event_id     uuid NOT NULL,
  PRIMARY KEY (service, event_id)
);

-- The effect of each step (the charge, the reservation, the shipment). It has no
-- unique constraint on purpose: a double effect would be recorded and counted.
CREATE TABLE IF NOT EXISTS effects (
  id           bigserial PRIMARY KEY,
  service      text NOT NULL,
  order_id     uuid NOT NULL,
  done_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS effects_by_order ON effects (service, order_id);

CREATE TABLE IF NOT EXISTS skipped_duplicates (
  id           bigserial PRIMARY KEY,
  service      text NOT NULL,
  event_id     uuid NOT NULL,
  skipped_at   timestamptz NOT NULL DEFAULT now()
);
`;

@Injectable()
export class Database implements OnApplicationShutdown {
  readonly pool = new pg.Pool({ connectionString: config.databaseUrl, max: 8 });

  constructor() {
    // Without a listener, a dropped idle connection would crash the process.
    this.pool.on('error', (error) => console.error('PostgreSQL connection lost:', error.message));
  }

  /** Safe to run from several processes at once: the lock lets one in at a time. */
  async migrate(): Promise<void> {
    await this.transaction(async (tx) => {
      await tx.query('SELECT pg_advisory_xact_lock(727001)');
      await tx.query(SCHEMA);
    });
  }

  async transaction<T>(work: (tx: pg.PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    let broken: Error | undefined;
    try {
      await client.query('BEGIN');
      const result = await work(client);
      await client.query('COMMIT');
      return result;
    } catch (error) {
      await client.query('ROLLBACK').catch((e: Error) => (broken = e));
      throw error;
    } finally {
      client.release(broken);
    }
  }

  async onApplicationShutdown(): Promise<void> {
    await this.pool.end();
  }
}
