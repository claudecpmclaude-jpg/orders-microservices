import { withTx, type Pool, type Tx } from "./db.js";
import type { Envelope } from "./events.js";

/**
 * Idempotent consumer: the event id is recorded in the same transaction as the
 * handler's writes. A redelivered event finds its id already there and is
 * skipped, so at-least-once delivery gives exactly-once effects.
 */
export async function handleOnce(
  pool: Pool,
  schema: string,
  event: Envelope,
  fn: (tx: Tx) => Promise<void>,
): Promise<boolean> {
  return withTx(pool, async (tx) => {
    const { rowCount } = await tx.query(
      `INSERT INTO ${schema}.processed_messages (event_id) VALUES ($1) ON CONFLICT DO NOTHING`,
      [event.id],
    );
    if (rowCount === 0) return false;
    await fn(tx);
    return true;
  });
}
