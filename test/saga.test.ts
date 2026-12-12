import { afterEach, beforeEach, describe, expect, it } from "vitest";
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
beforeEach(async () => {
  sys = await startSystem();
  await seed(sys, { mug: { price: 2_500, stock: 10 }, shirt: { price: 8_000, stock: 2 } });
});
afterEach(() => sys.stop());

describe("order saga", () => {
  it("confirms an order when stock and payment succeed", async () => {
    const res = await placeOrder(sys, {
      customerId: "c1",
      items: [
        { sku: "mug", qty: 2 },
        { sku: "shirt", qty: 1 },
      ],
    });
    expect(res.statusCode).toBe(201);
    const created = res.json();
    expect(created.status).toBe("PENDING");
    expect(created.totalCents).toBe(2 * 2_500 + 8_000);

    const order = await eventually(() => getOrder(sys, created.id), settled);
    expect(order.status).toBe("CONFIRMED");
    expect(await stockOf(sys, "mug")).toBe(8);
    expect(await stockOf(sys, "shirt")).toBe(1);
    const payment = await sys.payments.app.inject({ method: "GET", url: `/payments/${created.id}` });
    expect(payment.json().status).toBe("SUCCEEDED");
  });

  it("cancels without touching stock when an item is out of stock", async () => {
    const created = (
      await placeOrder(sys, {
        customerId: "c1",
        items: [
          { sku: "mug", qty: 1 },
          { sku: "shirt", qty: 3 },
        ],
      })
    ).json();
    const order = await eventually(() => getOrder(sys, created.id), settled);
    expect(order.status).toBe("CANCELLED");
    expect(order.reason).toBe("Out of stock: shirt");
    expect(await stockOf(sys, "mug")).toBe(10);
    expect(sys.gateway.calls).toHaveLength(0);
  });

  it("releases reserved stock when the payment is declined (compensation)", async () => {
    const created = (
      await placeOrder(sys, { customerId: "blocked-1", items: [{ sku: "mug", qty: 4 }] })
    ).json();
    const order = await eventually(() => getOrder(sys, created.id), settled);
    expect(order.status).toBe("CANCELLED");
    expect(order.reason).toBe("Card declined");
    await eventually(
      () => stockOf(sys, "mug"),
      (n) => n === 10,
    );
  });

  it("sells the last unit exactly once under concurrent orders", async () => {
    await seed(sys, { lamp: { price: 1_000, stock: 1 } });
    await sys.stop();
    // Three inventory instances consume in parallel, so the row lock is what prevents overselling.
    sys = await startSystem({ inventoryReplicas: 3 });
    await seed(sys, { lamp: { price: 1_000, stock: 1 } });
    const responses = await Promise.all(
      Array.from({ length: 12 }, (_, i) =>
        placeOrder(sys, { customerId: `c${i}`, items: [{ sku: "lamp", qty: 1 }] }),
      ),
    );
    const orders = await Promise.all(
      responses.map((r) => eventually(() => getOrder(sys, r.json().id), settled)),
    );
    expect(orders.filter((o) => o.status === "CONFIRMED")).toHaveLength(1);
    expect(orders.filter((o) => o.status === "CANCELLED")).toHaveLength(11);
    expect(await stockOf(sys, "lamp")).toBe(0);
  });
});
