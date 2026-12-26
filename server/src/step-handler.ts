import { randomUUID } from 'node:crypto';
import type { Database } from './database.js';
import { enqueue } from './outbox.js';
import { PIPELINE, type OrderEvent, type WorkerName } from './pipeline.js';

/**
 * One step of the pipeline. Marking the event as handled, recording the effect
 * and queueing the next event are one transaction: all of it happens, or none.
 */
export class StepHandler {
  constructor(
    private readonly db: Database,
    private readonly service: WorkerName,
  ) {}

  async handle(event: OrderEvent): Promise<'processed' | 'duplicate'> {
    return this.db.transaction(async (tx) => {
      const claimed = await tx.query(
        'INSERT INTO processed_events (service, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING',
        [this.service, event.eventId],
      );
      if (claimed.rowCount === 0) {
        await tx.query('INSERT INTO skipped_duplicates (service, event_id) VALUES ($1, $2)', [
          this.service,
          event.eventId,
        ]);
        return 'duplicate';
      }

      await tx.query('INSERT INTO effects (service, order_id) VALUES ($1, $2)', [
        this.service,
        event.orderId,
      ]);
      await enqueue(tx, this.service, PIPELINE[this.service].produces, {
        ...event,
        eventId: randomUUID(),
      });
      return 'processed';
    });
  }
}
