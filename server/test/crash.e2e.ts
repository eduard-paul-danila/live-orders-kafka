// Runs against the real stack: docker compose up -d, then npm run test:e2e.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import type { Stats } from '../src/live.service.js';
import { WORKERS } from '../src/pipeline.js';

const API = process.env.API_URL ?? 'http://localhost:3001';

const post = async (path: string, body = {}) => {
  const res = await fetch(`${API}/api/${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  assert.ok(res.ok, `${path}: ${res.status}`);
};
const stats = async () => (await (await fetch(`${API}/api/stats`)).json()) as Stats;

async function until(what: string, done: (s: Stats) => boolean, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const current = await stats();
    if (done(current)) return current;
    if (Date.now() > deadline) assert.fail(`${what}: ${JSON.stringify(current)}`);
    await sleep(200);
  }
}

const settled = (s: Stats) => s.totals.placed === s.totals.shipped;

for (const service of WORKERS) {
  for (const action of ['stop', 'crash']) {
    test(`${action} ${service} while orders are moving: none lost, none done twice`, async () => {
      for (const name of WORKERS) await post(`services/${name}/start`);
      await until('start clean', (s) => settled(s) && s.services?.[service] === 'running');
      const before = await stats();

      await post('orders', { count: 20 });
      // Let some orders reach the service, so it goes down with work in hand.
      await until(`${service} busy`, (s) => (s.lag?.[service] ?? 0) >= 2);
      await post(`services/${service}/${action}`);
      await until('down', (s) => ['stopped', 'crashed'].includes(s.services?.[service] ?? ''));
      await sleep(3000);
      const during = await stats();
      assert.ok(!settled(during), 'orders should be waiting while the service is down');

      await post(`services/${service}/start`);
      const end = await until('all shipped', settled);
      assert.equal(end.totals.placed, before.totals.placed + 20);
      assert.equal(end.totals.doubleEffects, 0);
    });
  }
}
