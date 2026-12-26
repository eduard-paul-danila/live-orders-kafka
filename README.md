# Live orders through Kafka

[![CI](https://github.com/eduard-paul-danila/live-orders-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/eduard-paul-danila/live-orders-kafka/actions/workflows/ci.yml)

Watch orders move through three services in real time, then **stop or crash a service from the page** and see that no order is lost and none is processed twice.

**[Try it live](https://orders.eduarddanila.dev)** · [Decisions and trade-offs](https://eduarddanila.dev/work/live-orders-kafka)

![Orders moving through the pipeline while the inventory service is crashed and restarted](docs/demo.gif)

This is a small demo project with made-up data. The payment, inventory and shipping work is simulated by a short pause.

**Stack:** TypeScript, NestJS 12, Next.js 16, PostgreSQL 18, Apache Kafka 4 (KRaft), Docker Compose

## Run it

You only need Docker.

```bash
docker compose up -d --build
```

Open http://localhost:3000 and try this:

1. **Place 20 orders**, then press **Crash** on Inventory while they are moving. Its queue grows; the other services keep working.
2. Press **Start**. Inventory picks up where it left off.
3. Press **Resend 5 old events**. Kafka delivers them again and the payment service skips them.
4. Stop Kafka itself with `docker compose stop kafka` and place more orders. They are saved in PostgreSQL and leave when you run `docker compose start kafka`.

`docker compose down -v` removes everything, data included.

## How it works

```mermaid
flowchart LR
    UI[Next.js page] -- place orders --> API[NestJS API]
    API -- orders.placed --> P[Payment]
    P -- orders.paid --> I[Inventory]
    I -- orders.reserved --> S[Shipping]
    S -- orders.shipped --> API
    API -- Server-Sent Events --> UI
```

Every arrow between services is a Kafka topic. No service calls another one, so one being down does not stop the rest.

| What could go wrong | What happens here |
|---|---|
| A service is killed in the middle of an order | The Kafka offset is committed only after the work is done, so the order is delivered again after the restart |
| The same event arrives twice | Its id is recorded in the same database transaction as its effect; the second delivery finds the id and is skipped |
| A service saves its work but dies before telling Kafka | The next event is written to an **outbox** table in that same transaction and published from there |
| Kafka is down | Events stay in the outbox and are retried |
| Events reach the page late or twice | An order's status only moves forward |

Together these give at-least-once delivery with effects that happen once.

**Stop** sends the process a SIGTERM: it finishes the orders in hand and leaves. **Crash** is a SIGKILL, with no chance to clean up. The three services run as separate processes under a small supervisor, so the page can really kill them without access to the Docker socket.

## Tests

```bash
cd server && npm ci
docker compose up -d
npm test            # 7 tests on a real PostgreSQL: atomic writes, duplicates, outbox retries, pruning
npm run test:e2e    # stops and crashes each service while 20 orders are moving
```

The end-to-end test uses the running stack. It checks that every order ships and counts any step that ran twice; the table of effects has no unique constraint, so a double effect would show up instead of being hidden.

## The public demo

`compose.deploy.yaml` adds what a shared page needs: no published ports, memory limits, a service that comes back 20 seconds after somebody stops it, at most 200 open orders, and finished orders deleted after about 6 hours. Kafka keeps its events for less time than the database keeps their ids, so a replayed event is still recognised.

```bash
docker network create web   # once, shared with the reverse proxy
docker compose -f compose.yaml -f compose.deploy.yaml up -d --build
```

## Where to look

```
server/src/
  step-handler.ts      one step of the pipeline: deduplicate, do the work, queue the next event
  outbox.ts            publishes saved events to Kafka
  kafka.ts             client settings and why they matter here
  live.service.ts      follows all topics, reads consumer lag, feeds the page
  supervisor.main.ts   starts, stops and kills the services
  demo-limits.ts       limits for the public demo, off by default
web/app/
  board.tsx            the page
  use-live-orders.ts   live stream and order state
```

## Left out on purpose

- **One Kafka broker, no replication.** This shows what happens when services fail, not when a disk does.
- **One PostgreSQL database for all services**, to keep the demo small. Each service only publishes its own outbox rows, so they could be split.
- **No failed payments or cancellations.** A real flow would need compensating steps, such as a refund when stock runs out.
- **No login.** Anyone who can open the page can stop the services, so `compose.yaml` binds its ports to `127.0.0.1` and the public demo has the limits above.
