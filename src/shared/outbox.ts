import type { Redis } from "ioredis";
import type { Pool, Tx } from "./db.js";
import type { Envelope } from "./events.js";
import type { Logger } from "./logger.js";

/**
 * Transactional outbox: the event is written in the SAME transaction as the
 * state change, so we never publish an event for a change that rolled back,
 * and never lose an event for a change that committed.
 */
export async function addToOutbox(tx: Tx, schema: string, stream: string, event: Envelope): Promise<void> {
  await tx.query(`INSERT INTO ${schema}.outbox (stream, event) VALUES ($1, $2)`, [stream, event]);
}

/**
 * Moves committed outbox rows to Redis Streams. Delivery is at-least-once: if
 * the process dies after XADD but before the UPDATE, the row is sent again,
 * and consumers de-duplicate by event id. `FOR UPDATE SKIP LOCKED` lets
 * several relay instances run side by side without sending a row twice
 * concurrently.
 */
export class OutboxRelay {
  private timer: NodeJS.Timeout | null = null;
  private running = false;

  constructor(
    private pool: Pool,
    private redis: Redis,
    private schema: string,
    private log: Logger,
    private intervalMs = 50,
    private batchSize = 100,
  ) {}

  /** Publishes one batch; returns how many rows were sent. */
  async publishBatch(): Promise<number> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const { rows } = await client.query<{ id: string; stream: string; event: Envelope }>(
        `SELECT id, stream, event FROM ${this.schema}.outbox
          WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`,
        [this.batchSize],
      );
      for (const row of rows) {
        await this.redis.xadd(row.stream, "*", "event", JSON.stringify(row.event));
      }
      if (rows.length > 0) {
        await client.query(
          `UPDATE ${this.schema}.outbox SET published_at = now() WHERE id = ANY($1::bigint[])`,
          [rows.map((r) => r.id)],
        );
      }
      await client.query("COMMIT");
      return rows.length;
    } catch (err) {
      await client.query("ROLLBACK").catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  start(): void {
    this.running = true;
    const tick = async () => {
      if (!this.running) return;
      try {
        while ((await this.publishBatch()) > 0) {
          /* drain */
        }
      } catch (err) {
        this.log.error({ err }, "outbox relay failed, retrying");
      }
      if (this.running) this.timer = setTimeout(tick, this.intervalMs);
    };
    void tick();
  }

  stop(): void {
    this.running = false;
    if (this.timer) clearTimeout(this.timer);
  }
}
