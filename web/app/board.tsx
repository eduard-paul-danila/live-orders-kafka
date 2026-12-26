'use client';

import { type CSSProperties, useMemo } from 'react';
import { type Order, STATUSES, type Status, useLiveOrders } from './use-live-orders';

const COLUMNS: { status: Status; service?: string; title: string }[] = [
  { status: 'placed', service: 'payment', title: 'Payment' },
  { status: 'paid', service: 'inventory', title: 'Inventory' },
  { status: 'reserved', service: 'shipping', title: 'Shipping' },
  { status: 'shipped', title: 'Shipped' },
];

const PER_ROW = 4;
const MAX_ROWS = 7;
const VISIBLE = PER_ROW * MAX_ROWS;

const STATE_LABEL: Record<string, string> = {
  running: 'Running',
  starting: 'Starting',
  stopping: 'Stopping',
  stopped: 'Stopped',
  crashed: 'Crashed',
};

const money = (cents: number) => `€${(cents / 100).toFixed(2)}`;

export function Board({ note }: { note?: string }) {
  const { orders, stats, connected, error, send, placeOrders } = useLiveOrders();

  const columns = useMemo(() => {
    const groups: Record<Status, Order[]> = { placed: [], paid: [], reserved: [], shipped: [] };
    for (const order of orders.values()) groups[order.status].push(order);
    for (const status of STATUSES) {
      // Queues show who is next first; the last column shows the newest first.
      groups[status].sort((a, b) =>
        status === 'shipped' ? b.number - a.number : a.number - b.number,
      );
    }
    return groups;
  }, [orders]);

  const chips = COLUMNS.flatMap(({ status }, column) =>
    columns[status].slice(0, VISIBLE).map((order, index) => ({ order, column, index })),
  ).sort((a, b) => a.order.number - b.order.number); // stable DOM order keeps the animation smooth

  return (
    <main>
      <header className="top">
        <div>
          <h1>Live orders through Kafka</h1>
          <p>Stop or crash a service while orders are moving. They wait in Kafka until it returns.</p>
          <p className="links">
            <a href="https://github.com/eduard-paul-danila/live-orders-kafka">Source code</a>
            <a href="https://eduarddanila.dev/work/live-orders-kafka">How it was built</a>
          </p>
        </div>
        <div className="actions">
          <button className="primary" onClick={() => placeOrders(20)}>
            Place 20 orders
          </button>
          <button onClick={() => placeOrders(1)}>Place 1</button>
          <button
            onClick={() => send('duplicates')}
            title="Publishes the last 5 'order placed' events to Kafka a second time"
          >
            Resend 5 old events
          </button>
        </div>
      </header>

      {note && <p className="note">{note}</p>}
      <Summary stats={stats} connected={connected} error={error} />

      <div className="scroller">
        <section className="board" aria-label="Order pipeline">
          {COLUMNS.map(({ status, service, title }) => (
            <Column
              key={status}
              title={title}
              state={service ? (stats?.services?.[service] ?? 'unknown') : undefined}
              waiting={columns[status].length}
              shipped={stats?.totals.shipped ?? 0}
              lag={service ? stats?.lag?.[service] : undefined}
              onAction={(action) => send(`services/${service}/${action}`)}
            />
          ))}
          <div className="chips">
            {chips.map(({ order, column, index }) => (
              <span
                key={order.id}
                className={`chip ${order.status}`}
                title={`#${order.number} ${order.item}, ${money(order.amountCents)}`}
                style={
                  {
                    '--col': column,
                    '--slot': index % PER_ROW,
                    '--row': Math.floor(index / PER_ROW),
                  } as CSSProperties
                }
              >
                {order.number}
              </span>
            ))}
          </div>
        </section>
      </div>
    </main>
  );
}

function Column(props: {
  title: string;
  state?: string;
  waiting: number;
  shipped: number;
  lag?: number;
  onAction: (action: 'start' | 'stop' | 'crash') => void;
}) {
  const { title, state, waiting, shipped, lag, onAction } = props;
  const isService = state !== undefined;
  const hidden = isService ? waiting - VISIBLE : shipped - Math.min(waiting, VISIBLE);
  const down = state === 'stopped' || state === 'crashed';

  return (
    <article className={`column ${down ? 'down' : ''}`}>
      <div className="column-head">
        <h2>{title}</h2>
        {isService && (
          <span className={`state ${state}`} role="status">
            {STATE_LABEL[state] ?? 'Unknown'}
          </span>
        )}
      </div>
      <p className="count">
        <strong>{isService ? waiting : shipped}</strong> {isService ? 'waiting' : 'orders done'}
      </p>
      <p className="lag">
        {isService ? `Kafka lag: ${lag ?? 'unavailable'}` : 'Paid, reserved and shipped'}
      </p>
      <div className="controls">
        {isService &&
          (down ? (
            <button className="start" onClick={() => onAction('start')}>
              Start
            </button>
          ) : (
            <>
              <button disabled={state !== 'running'} onClick={() => onAction('stop')}>
                Stop
              </button>
              <button
                className="crash"
                disabled={state !== 'running'}
                onClick={() => onAction('crash')}
                title="Kills the process at once (SIGKILL), even in the middle of an order"
              >
                Crash
              </button>
            </>
          ))}
      </div>
      <div className="lane" />
      <p className="more">{hidden > 0 ? `and ${hidden} more` : ''}</p>
    </article>
  );
}

function Summary({
  stats,
  connected,
  error,
}: Pick<ReturnType<typeof useLiveOrders>, 'stats' | 'connected' | 'error'>) {
  if (error) return <p className="summary bad">{error}</p>;
  if (!connected || !stats) return <p className="summary">Connecting to the live stream…</p>;

  const { placed, shipped, doubleEffects, duplicatesSkipped, outboxPending } = stats.totals;
  const open = placed - shipped;
  const down = Object.entries(stats.services ?? {})
    .filter(([, state]) => state === 'stopped' || state === 'crashed')
    .map(([name]) => name[0].toUpperCase() + name.slice(1));

  let message = 'No orders yet. Place some to start.';
  let tone = '';
  if (doubleEffects > 0) {
    message = `${doubleEffects} steps ran twice. This should never happen.`;
    tone = 'bad';
  } else if (stats.lag === null) {
    message = `Kafka is not reachable. ${outboxPending} events are saved in PostgreSQL and will be sent when it returns.`;
    tone = 'warn';
  } else if (open > 0 && down.length > 0) {
    message = `${open} orders in progress. ${down.join(' and ')} ${down.length > 1 ? 'are' : 'is'} down, so orders are waiting in Kafka.`;
    tone = 'warn';
  } else if (open > 0) {
    message = `${open} orders in progress.`;
  } else if (placed > 0) {
    message = `All ${placed} orders shipped. None lost, none processed twice.`;
    tone = 'good';
  }

  return (
    <div className={`summary ${tone}`}>
      <p role="status">{message}</p>
      <dl>
        <div>
          <dt>Placed</dt>
          <dd>{placed}</dd>
        </div>
        <div>
          <dt>Shipped</dt>
          <dd>{shipped}</dd>
        </div>
        <div>
          <dt>Duplicate events skipped</dt>
          <dd>{duplicatesSkipped}</dd>
        </div>
      </dl>
    </div>
  );
}
