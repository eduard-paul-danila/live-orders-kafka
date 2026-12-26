'use client';

import { useCallback, useEffect, useState } from 'react';

export const STATUSES = ['placed', 'paid', 'reserved', 'shipped'] as const;
export type Status = (typeof STATUSES)[number];

export interface Order {
  id: string;
  number: number;
  item: string;
  amountCents: number;
  status: Status;
}

export interface Stats {
  totals: {
    placed: number;
    shipped: number;
    doubleEffects: number;
    duplicatesSkipped: number;
    outboxPending: number;
  };
  lag: Record<string, number> | null;
  services: Record<string, string> | null;
}

/** Orders kept in memory; older shipped ones are dropped first. */
const MAX_SHIPPED = 60;

function merge(current: Map<string, Order>, incoming: Order[]): Map<string, Order> {
  const next = new Map(current);
  for (const order of incoming) {
    const known = next.get(order.id);
    // Events can arrive late or twice; an order never moves backwards.
    if (known && STATUSES.indexOf(known.status) >= STATUSES.indexOf(order.status)) continue;
    next.set(order.id, order);
  }
  const shipped = [...next.values()].filter((o) => o.status === 'shipped');
  shipped
    .sort((a, b) => b.number - a.number)
    .slice(MAX_SHIPPED)
    .forEach((o) => next.delete(o.id));
  return next;
}

export function useLiveOrders() {
  const [orders, setOrders] = useState<Map<string, Order>>(new Map());
  const [stats, setStats] = useState<Stats | null>(null);
  const [connected, setConnected] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const source = new EventSource('/api/live');
    source.onopen = async () => {
      setConnected(true);
      // Load after the stream opens, so nothing falls between the two.
      const res = await fetch('/api/orders').catch(() => null);
      if (res?.ok) {
        const snapshot = (await res.json()) as Order[];
        setOrders((current) => merge(current, snapshot));
      }
    };
    source.onerror = () => setConnected(false);
    source.addEventListener('order', (e) => {
      const order = JSON.parse(e.data) as Order;
      setOrders((current) => merge(current, [order]));
    });
    source.addEventListener('stats', (e) => setStats(JSON.parse(e.data) as Stats));
    return () => source.close();
  }, []);

  const send = useCallback(async (path: string, body: object = {}) => {
    const res = await fetch(`/api/${path}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    }).catch(() => null);
    if (res?.ok) {
      setError(null);
      return res.json();
    }
    const detail = await res?.json().catch(() => null);
    setError(detail?.message ?? 'The request failed. Is the API running?');
    return null;
  }, []);

  const placeOrders = useCallback(
    async (count: number) => {
      const placed = (await send('orders', { count })) as Order[] | null;
      if (placed) setOrders((current) => merge(current, placed));
    },
    [send],
  );

  return { orders, stats, connected, error, send, placeOrders };
}
