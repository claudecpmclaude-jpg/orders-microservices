import { createHash, randomUUID } from "node:crypto";
import { z } from "zod";
import { withTx } from "../../shared/db.js";
import { makeEvent } from "../../shared/events.js";
import { handleOnce } from "../../shared/inbox.js";
import { addToOutbox } from "../../shared/outbox.js";
import { createHttp, HttpError } from "../../shared/http.js";
import type { ServiceContext, ServiceDefinition } from "../../shared/service.js";

export type OrderStatus = "PENDING" | "STOCK_RESERVED" | "CONFIRMED" | "CANCELLED";

const ddl = `
  CREATE TABLE IF NOT EXISTS {schema}.products (
    sku          text PRIMARY KEY,
    price_cents  integer NOT NULL CHECK (price_cents > 0)
  );
  CREATE TABLE IF NOT EXISTS {schema}.orders (
    id           uuid PRIMARY KEY,
    customer_id  text        NOT NULL,
    items        jsonb       NOT NULL,
    total_cents  integer     NOT NULL,
    status       text        NOT NULL CHECK (status IN ('PENDING','STOCK_RESERVED','CONFIRMED','CANCELLED')),
    reason       text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
  );
  CREATE TABLE IF NOT EXISTS {schema}.idempotency_keys (
    key           text PRIMARY KEY,
    request_hash  text        NOT NULL,
    order_id      uuid,
    created_at    timestamptz NOT NULL DEFAULT now()
  );
`;

export const createOrderBody = z.object({
  customerId: z.string().min(1).max(100),
  items: z
    .array(z.object({ sku: z.string().min(1).max(64), qty: z.number().int().min(1).max(1000) }))
    .min(1)
    .max(50)
    .refine(
      (items) => new Set(items.map((i) => i.sku)).size === items.length,
      "each sku may appear only once",
    ),
});

/** Same body → same hash, whatever the key order the client used. */
export function requestHash(body: z.infer<typeof createOrderBody>): string {
  const canonical = {
    customerId: body.customerId,
    items: [...body.items].sort((a, b) => a.sku.localeCompare(b.sku)),
  };
  return createHash("sha256").update(JSON.stringify(canonical)).digest("hex");
}

function toDto(row: Record<string, unknown>) {
  return {
    id: row.id,
    customerId: row.customer_id,
    items: row.items,
    totalCents: row.total_cents,
    status: row.status as OrderStatus,
    reason: row.reason ?? null,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

function http(ctx: ServiceContext) {
  const { pool, schema, streams } = ctx;
  const app = createHttp();

  app.put("/products/:sku", async (req) => {
    const { sku } = z.object({ sku: z.string().min(1).max(64) }).parse(req.params);
    const { priceCents } = z.object({ priceCents: z.number().int().positive() }).parse(req.body);
    await pool.query(
      `INSERT INTO ${schema}.products (sku, price_cents) VALUES ($1, $2)
       ON CONFLICT (sku) DO UPDATE SET price_cents = EXCLUDED.price_cents`,
      [sku, priceCents],
    );
    return { sku, priceCents };
  });

  app.post("/orders", async (req, reply) => {
    const key = z.string().min(1).max(100).safeParse(req.headers["idempotency-key"]);
    if (!key.success) throw new HttpError(400, "Idempotency-Key header is required");
    const body = createOrderBody.parse(req.body);
    const hash = requestHash(body);

    const result = await withTx(pool, async (tx) => {
      // If two requests race with the same key, the second INSERT waits for the
      // first transaction and then sees the row, so only one order is created.
      const claimed = await tx.query(
        `INSERT INTO ${schema}.idempotency_keys (key, request_hash) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
        [key.data, hash],
      );
      if (claimed.rowCount === 0) {
        const { rows } = await tx.query(
          `SELECT request_hash, order_id FROM ${schema}.idempotency_keys WHERE key = $1`,
          [key.data],
        );
        if (rows[0].request_hash !== hash)
          throw new HttpError(422, "Idempotency-Key was already used with a different request");
        const order = await tx.query(`SELECT * FROM ${schema}.orders WHERE id = $1`, [rows[0].order_id]);
        return { replayed: true, order: order.rows[0] };
      }

      const skus = body.items.map((i) => i.sku);
      const prices = await tx.query<{ sku: string; price_cents: number }>(
        `SELECT sku, price_cents FROM ${schema}.products WHERE sku = ANY($1)`,
        [skus],
      );
      const priceOf = new Map(prices.rows.map((p) => [p.sku, p.price_cents]));
      const unknown = skus.filter((s) => !priceOf.has(s));
      if (unknown.length) throw new HttpError(422, `Unknown products: ${unknown.join(", ")}`);

      const id = randomUUID();
      const items = body.items.map((i) => ({ ...i, unitPriceCents: priceOf.get(i.sku)! }));
      const total = items.reduce((sum, i) => sum + i.qty * i.unitPriceCents, 0);
      const { rows } = await tx.query(
        `INSERT INTO ${schema}.orders (id, customer_id, items, total_cents, status)
         VALUES ($1, $2, $3, $4, 'PENDING') RETURNING *`,
        [id, body.customerId, JSON.stringify(items), total],
      );
      await tx.query(`UPDATE ${schema}.idempotency_keys SET order_id = $1 WHERE key = $2`, [id, key.data]);
      await addToOutbox(
        tx,
        schema,
        streams.orders,
        makeEvent("OrderPlaced", { orderId: id, items: body.items }, id),
      );
      return { replayed: false, order: rows[0] };
    });

    if (result.replayed) reply.header("Idempotent-Replayed", "true");
    return reply.status(result.replayed ? 200 : 201).send(toDto(result.order));
  });

  app.get("/orders/:id", async (req) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(req.params);
    const { rows } = await pool.query(`SELECT * FROM ${schema}.orders WHERE id = $1`, [id]);
    if (!rows[0]) throw new HttpError(404, "Order not found");
    return toDto(rows[0]);
  });

  return app;
}

/**
 * The order service orchestrates the saga:
 *   PENDING --StockReserved--> STOCK_RESERVED --PaymentSucceeded--> CONFIRMED
 *      \--StockRejected--> CANCELLED      \--PaymentFailed--> CANCELLED (+ OrderCancelled so stock is released)
 * Every transition is guarded by the current status, so late or duplicated
 * events cannot move an order backwards.
 */
function handler(ctx: ServiceContext) {
  const { pool, schema, streams } = ctx;
  return async (event: Parameters<typeof handleOnce>[2]) => {
    await handleOnce(pool, schema, event, async (tx) => {
      const orderId = (event.data as { orderId: string }).orderId;
      const move = (from: OrderStatus, to: OrderStatus, reason: string | null = null) =>
        tx.query(
          `UPDATE ${schema}.orders SET status = $3, reason = $4, updated_at = now()
            WHERE id = $1 AND status = $2 RETURNING customer_id, total_cents`,
          [orderId, from, to, reason],
        );

      switch (event.type) {
        case "StockReserved": {
          const { rows } = await move("PENDING", "STOCK_RESERVED");
          if (rows[0]) {
            await addToOutbox(
              tx,
              schema,
              streams.orders,
              makeEvent(
                "PaymentRequested",
                { orderId, customerId: rows[0].customer_id, amountCents: rows[0].total_cents },
                orderId,
              ),
            );
          }
          break;
        }
        case "StockRejected":
          await move("PENDING", "CANCELLED", (event.data as { reason: string }).reason);
          break;
        case "PaymentSucceeded":
          await move("STOCK_RESERVED", "CONFIRMED");
          break;
        case "PaymentFailed": {
          const reason = (event.data as { reason: string }).reason;
          const { rows } = await move("STOCK_RESERVED", "CANCELLED", reason);
          if (rows[0]) {
            // Compensation: give the reserved stock back.
            await addToOutbox(
              tx,
              schema,
              streams.orders,
              makeEvent("OrderCancelled", { orderId, reason }, orderId),
            );
          }
          break;
        }
        default:
          break;
      }
    });
    ctx.log.debug({ type: event.type, correlationId: event.correlationId }, "event handled");
  };
}

export const ordersService: ServiceDefinition = {
  name: "orders",
  ddl,
  subscribes: (s) => [s.inventory, s.payments],
  handler,
  http,
};
