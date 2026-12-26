export const config = {
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://orders:orders@localhost:5433/orders',
  kafkaBrokers: (process.env.KAFKA_BROKERS ?? 'localhost:9094').split(','),
  apiPort: Number(process.env.PORT ?? 3001),
  supervisorUrl: process.env.SUPERVISOR_URL ?? 'http://localhost:3002',
  supervisorPort: Number(process.env.SUPERVISOR_PORT ?? 3002),
  /** Simulated work per order, so a person can follow the orders on the page. */
  workMs: Number(process.env.WORK_MS ?? 700),
  outboxIntervalMs: 200,
  /** Limits for a public, shared demo (see compose.deploy.yaml). Zero turns one off. */
  demo: {
    autoRestartMs: Number(process.env.DEMO_AUTO_RESTART_MS ?? 0),
    maxOpenOrders: Number(process.env.DEMO_MAX_OPEN_ORDERS ?? 0),
    actionsPerMinute: Number(process.env.DEMO_ACTIONS_PER_MINUTE ?? 0),
    retentionHours: Number(process.env.DEMO_RETENTION_HOURS ?? 0),
  },
};
