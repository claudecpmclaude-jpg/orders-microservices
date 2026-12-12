import { z } from "zod";
import { withTx } from "../../shared/db.js";
import { makeEvent, type Envelope, type EventData } from "../../shared/events.js";
import { addToOutbox } from "../../shared/outbox.js";
import { createHttp, HttpError } from "../../shared/http.js";
import type { ServiceContext, ServiceDefinition } from "../../shared/service.js";
import { FakeGateway, type PaymentGateway } from "./gateway.js";

const ddl = `
  CREATE TABLE IF NOT EXISTS {schema}.payments (
    order_id      uuid PRIMARY KEY,
    customer_id   text        NOT NULL,
    amount_cents  integer     NOT NULL,
    status        text        NOT NULL CHECK (status IN ('SUCCEEDED','FAILED')),
    payment_id    text,
    reason        text,
    created_at    timestamptz NOT NULL DEFAULT now()
  );
`;

/**
 * The charge is an external call, so it cannot sit inside our database
 * transaction. Instead:
 *  1. skip if this order already has a payment row (redelivery);
 *  2. charge with the order id as idempotency key (a retry after a crash
 *     gets the processor's first answer, never a second charge);
 *  3. store the result and the outgoing event in one transaction. The
 *     primary key on order_id makes a concurrent duplicate fail and retry.
 */
export function paymentsHandler(ctx: ServiceContext, gateway: PaymentGateway) {
  const { pool, schema, streams } = ctx;
  return async (event: Envelope) => {
    if (event.type !== "PaymentRequested") return;
    const data = event.data as EventData<"PaymentRequested">;
    const existing = await pool.query(`SELECT 1 FROM ${schema}.payments WHERE order_id = $1`, [data.orderId]);
    if (existing.rowCount) return;

    const result = await gateway.charge({
      idempotencyKey: data.orderId,
      customerId: data.customerId,
      amountCents: data.amountCents,
    });

    await withTx(pool, async (tx) => {
      const inserted = await tx.query(
        `INSERT INTO ${schema}.payments (order_id, customer_id, amount_cents, status, payment_id, reason)
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (order_id) DO NOTHING`,
        [
          data.orderId,
          data.customerId,
          data.amountCents,
          result.ok ? "SUCCEEDED" : "FAILED",
          result.paymentId ?? null,
          result.reason ?? null,
        ],
      );
      if (inserted.rowCount === 0) return;
      const out = result.ok
        ? makeEvent(
            "PaymentSucceeded",
            { orderId: data.orderId, paymentId: result.paymentId! },
            event.correlationId,
          )
        : makeEvent(
            "PaymentFailed",
            { orderId: data.orderId, reason: result.reason ?? "Payment failed" },
            event.correlationId,
          );
      await addToOutbox(tx, schema, streams.payments, out);
    });
  };
}

function http(ctx: ServiceContext) {
  const app = createHttp();
  app.get("/payments/:orderId", async (req) => {
    const { orderId } = z.object({ orderId: z.string().uuid() }).parse(req.params);
    const { rows } = await ctx.pool.query(`SELECT * FROM ${ctx.schema}.payments WHERE order_id = $1`, [
      orderId,
    ]);
    if (!rows[0]) throw new HttpError(404, "No payment for this order");
    return rows[0];
  });
  return app;
}

export function makePaymentsService(gateway: PaymentGateway = new FakeGateway()): ServiceDefinition {
  return {
    name: "payments",
    ddl,
    subscribes: (s) => [s.orders],
    handler: (ctx) => paymentsHandler(ctx, gateway),
    http,
  };
}
