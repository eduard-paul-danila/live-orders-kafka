/**
 * The order pipeline. Each service listens to one topic and announces its own
 * result on another; no service knows who comes next.
 */
export const WORKERS = ['payment', 'inventory', 'shipping'] as const;
export type WorkerName = (typeof WORKERS)[number];

export interface Step {
  consumes: string;
  produces: string;
  /** Order status once this step is done. */
  status: OrderStatus;
}

export const STATUSES = ['placed', 'paid', 'reserved', 'shipped'] as const;
export type OrderStatus = (typeof STATUSES)[number];

export const PLACED_TOPIC = 'orders.placed';

export const PIPELINE: Record<WorkerName, Step> = {
  payment: { consumes: PLACED_TOPIC, produces: 'orders.paid', status: 'paid' },
  inventory: { consumes: 'orders.paid', produces: 'orders.reserved', status: 'reserved' },
  shipping: { consumes: 'orders.reserved', produces: 'orders.shipped', status: 'shipped' },
};

export const TOPICS = [PLACED_TOPIC, ...WORKERS.map((w) => PIPELINE[w].produces)];

export const PARTITIONS = 3;

export function isWorker(name: string): name is WorkerName {
  return (WORKERS as readonly string[]).includes(name);
}

export function statusForTopic(topic: string): OrderStatus {
  if (topic === PLACED_TOPIC) return 'placed';
  const worker = WORKERS.find((w) => PIPELINE[w].produces === topic);
  if (!worker) throw new Error(`Unknown topic ${topic}`);
  return PIPELINE[worker].status;
}

export interface OrderEvent {
  /** Same id on every redelivery; consumers deduplicate on it. */
  eventId: string;
  orderId: string;
  number: number;
  item: string;
  amountCents: number;
}
