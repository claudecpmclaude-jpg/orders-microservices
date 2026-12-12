import { randomUUID } from "node:crypto";
import { afterEach, describe, expect, it } from "vitest";
import { makeEvent } from "../src/shared/events.js";
import {
  eventually,
  getOrder,
  placeOrder,
  seed,
  settled,
  startSystem,
  stockOf,
  type System,
} from "./harness.js";

let sys: System;
afterEach(() => sys.stop());

describe("idempotent API", () => {
  it("returns the same order for a repeated Idempotency-Key", async () => {
    sys = await startSystem();
    await seed(sys, { mug: { price: 2_500, stock: 10 } });
    const key = randomUUID();
    const body = { customerId: "c1", items: [{ sku: "mug", qty: 1 }] };
    const [a, b] = await Promise.all([placeOrder(sys, body, key), placeOrder(sys, body, key)]);
    expect(a.json().id).toBe(b.json().id);
    expect([a.statusCode, b.statusCode].sort()).toEqual([200, 201]);

    const third = await placeOrder(sys, body, key);
    expect(third.statusCode).toBe(200);
    expect(third.headers["idempotent-replayed"]).toBe("true");

    await eventually(() => getOrder(sys, a.json().id), settled);
    expect(await stockOf(sys, "mug")).toBe(9);
    expect(sys.gateway.calls).toHaveLength(1);
  });

  it("rejects a reused key with a different body, a missing key and bad input", async () => {
    sys = await startSystem();
    await seed(sys, { mug: { price: 2_500, stock: 10 } });
    const key = randomUUID();
    await placeOrder(sys, { customerId: "c1", items: [{ sku: "mug", qty: 1 }] }, key);
    expect(
      (await placeOrder(sys, { customerId: "c1", items: [{ sku: "mug", qty: 2 }] }, key)).statusCode,
    ).toBe(422);

    const noKey = await sys.orders.app.inject({
      method: "POST",
      url: "/orders",
      payload: { customerId: "c1", items: [{ sku: "mug", qty: 1 }] },
    });
    expect(noKey.statusCode).toBe(400);
    expect((await placeOrder(sys, { customerId: "c1", items: [] })).statusCode).toBe(400);
    expect((await placeOrder(sys, { customerId: "c1", items: [{ sku: "nope", qty: 1 }] })).statusCode).toBe(
      422,
    );
  });
});

describe("messaging guarantees", () => {
  it("applies a duplicated event only once", async () => {
    sys = await startSystem();
    await seed(sys, { mug: { price: 2_500, stock: 10 } });
    const orderId = randomUUID();
    const event = makeEvent("OrderPlaced", { orderId, items: [{ sku: "mug", qty: 3 }] }, orderId);
    const stream = `${sys.ns}:orders.events`;
    // Simulate at-least-once delivery: the same event arrives twice.
    await sys.orders.ctx.redis.xadd(stream, "*", "event", JSON.stringify(event));
    await sys.orders.ctx.redis.xadd(stream, "*", "event", JSON.stringify(event));

    await eventually(
      () => stockOf(sys, "mug"),
      (n) => n === 7,
    );
    await new Promise((r) => setTimeout(r, 300));
    expect(await stockOf(sys, "mug")).toBe(7);
  });

  it("keeps events in the outbox until the relay publishes them", async () => {
    sys = await startSystem({ relay: false });
    await seed(sys, { mug: { price: 2_500, stock: 10 } });
    const created = (await placeOrder(sys, { customerId: "c1", items: [{ sku: "mug", qty: 1 }] })).json();

    // The order committed together with its OrderPlaced event, but nothing was published yet.
    await new Promise((r) => setTimeout(r, 300));
    expect((await getOrder(sys, created.id)).status).toBe("PENDING");
    const pending = await sys.orders.ctx.pool.query(
      `SELECT count(*)::int AS n FROM ${sys.orders.ctx.schema}.outbox WHERE published_at IS NULL`,
    );
    expect(pending.rows[0].n).toBe(1);

    // Bring the relays up (as after a crash or restart): the saga completes.
    for (const s of [sys.orders, sys.inventory, sys.payments]) s.relay.start();
    expect((await eventually(() => getOrder(sys, created.id), settled)).status).toBe("CONFIRMED");
  });

  it("moves a malformed message to the dead-letter stream instead of blocking", async () => {
    sys = await startSystem();
    await seed(sys, { mug: { price: 2_500, stock: 10 } });
    await sys.orders.ctx.redis.xadd(`${sys.ns}:orders.events`, "*", "event", "{not json");
    const created = (await placeOrder(sys, { customerId: "c1", items: [{ sku: "mug", qty: 1 }] })).json();
    expect((await eventually(() => getOrder(sys, created.id), settled)).status).toBe("CONFIRMED");
    const dead = await eventually(
      () => sys.orders.ctx.redis.xlen(`${sys.ns}:dead-letter`),
      (n) => n >= 1,
    );
    expect(dead).toBeGreaterThanOrEqual(1);
  });
});
