import { z } from "zod";
import { makeEvent, type Envelope, type EventData } from "../../shared/events.js";
import { handleOnce } from "../../shared/inbox.js";
import { addToOutbox } from "../../shared/outbox.js";
import { createHttp, HttpError } from "../../shared/http.js";
import type { Tx } from "../../shared/db.js";
import type { ServiceContext, ServiceDefinition } from "../../shared/service.js";

const ddl = `
  CREATE TABLE IF NOT EXISTS {schema}.stock (
    sku        text PRIMARY KEY,
    available  integer NOT NULL CHECK (available >= 0)
  );
  CREATE TABLE IF NOT EXISTS {schema}.reservations (
    order_id   uuid    NOT NULL,
    sku        text    NOT NULL REFERENCES {schema}.stock (sku),
    qty        integer NOT NULL CHECK (qty > 0),
    released   boolean NOT NULL DEFAULT false,
    PRIMARY KEY (order_id, sku)
  );
`;

/**
 * Reserves every line of an order or none of them. Rows are locked in sku
 * order so two orders touching the same products can never deadlock.
 */
export async function reserve(
  tx: Tx,
  schema: string,
  data: EventData<"OrderPlaced">,
): Promise<string | null> {
  const skus = data.items.map((i) => i.sku).sort();
  const { rows } = await tx.query<{ sku: string; available: number }>(
    `SELECT sku, available FROM ${schema}.stock WHERE sku = ANY($1) ORDER BY sku FOR UPDATE`,
    [skus],
  );
  const available = new Map(rows.map((r) => [r.sku, r.available]));
  const short = data.items.filter((i) => (available.get(i.sku) ?? 0) < i.qty).map((i) => i.sku);
  if (short.length) return `Out of stock: ${short.sort().join(", ")}`;

  for (const item of data.items) {
    await tx.query(`UPDATE ${schema}.stock SET available = available - $2 WHERE sku = $1`, [
      item.sku,
      item.qty,
    ]);
    await tx.query(`INSERT INTO ${schema}.reservations (order_id, sku, qty) VALUES ($1, $2, $3)`, [
      data.orderId,
      item.sku,
      item.qty,
    ]);
  }
  return null;
}

export async function release(tx: Tx, schema: string, orderId: string): Promise<number> {
  const { rows } = await tx.query<{ sku: string; qty: number }>(
    `UPDATE ${schema}.reservations SET released = true
      WHERE order_id = $1 AND NOT released RETURNING sku, qty`,
    [orderId],
  );
  for (const r of rows.sort((a, b) => a.sku.localeCompare(b.sku))) {
    await tx.query(`UPDATE ${schema}.stock SET available = available + $2 WHERE sku = $1`, [r.sku, r.qty]);
  }
  return rows.length;
}

function handler(ctx: ServiceContext) {
  const { pool, schema, streams } = ctx;
  return async (event: Envelope) => {
    await handleOnce(pool, schema, event, async (tx) => {
      if (event.type === "OrderPlaced") {
        const data = event.data as EventData<"OrderPlaced">;
        const problem = await reserve(tx, schema, data);
        const out = problem
          ? makeEvent("StockRejected", { orderId: data.orderId, reason: problem }, event.correlationId)
          : makeEvent("StockReserved", { orderId: data.orderId }, event.correlationId);
        await addToOutbox(tx, schema, streams.inventory, out);
      } else if (event.type === "OrderCancelled") {
        await release(tx, schema, (event.data as EventData<"OrderCancelled">).orderId);
      }
    });
  };
}

function http(ctx: ServiceContext) {
  const { pool, schema } = ctx;
  const app = createHttp();
  const skuParam = z.object({ sku: z.string().min(1).max(64) });

  app.put("/stock/:sku", async (req) => {
    const { sku } = skuParam.parse(req.params);
    const { available } = z.object({ available: z.number().int().min(0) }).parse(req.body);
    await pool.query(
      `INSERT INTO ${schema}.stock (sku, available) VALUES ($1, $2)
       ON CONFLICT (sku) DO UPDATE SET available = EXCLUDED.available`,
      [sku, available],
    );
    return { sku, available };
  });

  app.get("/stock/:sku", async (req) => {
    const { sku } = skuParam.parse(req.params);
    const { rows } = await pool.query(`SELECT sku, available FROM ${schema}.stock WHERE sku = $1`, [sku]);
    if (!rows[0]) throw new HttpError(404, "Unknown sku");
    return rows[0];
  });

  return app;
}

export const inventoryService: ServiceDefinition = {
  name: "inventory",
  ddl,
  subscribes: (s) => [s.orders],
  handler,
  http,
};
