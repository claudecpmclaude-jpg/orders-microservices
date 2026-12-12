import pg from "pg";

export type Pool = pg.Pool;
export type Tx = pg.PoolClient;

export function createPool(connectionString: string): Pool {
  return new pg.Pool({ connectionString, max: 10 });
}

/** Runs `fn` inside a transaction and commits, or rolls back if it throws. */
export async function withTx<T>(pool: Pool, fn: (tx: Tx) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const result = await fn(client);
    await client.query("COMMIT");
    return result;
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
}

/** Every service owns one schema. Outbox and inbox tables are the same everywhere. */
export async function ensureSchema(pool: Pool, schema: string, ddl: string): Promise<void> {
  await pool.query(`CREATE SCHEMA IF NOT EXISTS ${schema}`);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS ${schema}.outbox (
      id            bigserial PRIMARY KEY,
      stream        text        NOT NULL,
      event         jsonb       NOT NULL,
      created_at    timestamptz NOT NULL DEFAULT now(),
      published_at  timestamptz
    );
    CREATE INDEX IF NOT EXISTS outbox_unpublished ON ${schema}.outbox (id) WHERE published_at IS NULL;
    CREATE TABLE IF NOT EXISTS ${schema}.processed_messages (
      event_id      uuid        PRIMARY KEY,
      processed_at  timestamptz NOT NULL DEFAULT now()
    );
  `);
  await pool.query(ddl.replaceAll("{schema}", schema));
}
