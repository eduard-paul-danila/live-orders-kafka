// Must be the first import of a test: it points the app at its own database.
import pg from 'pg';

const admin = process.env.TEST_POSTGRES_URL ?? 'postgres://orders:orders@localhost:5433/orders';
const testUrl = new URL(admin);
testUrl.pathname = '/orders_test';
process.env.DATABASE_URL = testUrl.toString();

const client = new pg.Client({ connectionString: admin });
await client.connect();
const { rowCount } = await client.query("SELECT 1 FROM pg_database WHERE datname = 'orders_test'");
if (rowCount === 0) await client.query('CREATE DATABASE orders_test');
await client.end();
