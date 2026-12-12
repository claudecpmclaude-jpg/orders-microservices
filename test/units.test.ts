import { describe, expect, it } from "vitest";
import { requestHash } from "../src/services/orders/service.js";
import { FakeGateway } from "../src/services/payments/gateway.js";
import { makeEvent, parseEvent } from "../src/shared/events.js";

describe("requestHash", () => {
  it("ignores item order but not content", () => {
    const a = requestHash({
      customerId: "c",
      items: [
        { sku: "a", qty: 1 },
        { sku: "b", qty: 2 },
      ],
    });
    const b = requestHash({
      customerId: "c",
      items: [
        { sku: "b", qty: 2 },
        { sku: "a", qty: 1 },
      ],
    });
    const c = requestHash({
      customerId: "c",
      items: [
        { sku: "a", qty: 1 },
        { sku: "b", qty: 3 },
      ],
    });
    expect(a).toBe(b);
    expect(a).not.toBe(c);
  });
});

describe("events", () => {
  it("round-trips and validates payloads", () => {
    const id = "6f1c2b8e-3f6a-4f0e-9a51-2b9b0c1d2e3f";
    const event = makeEvent("StockReserved", { orderId: id }, id);
    expect(parseEvent(JSON.stringify(event))).toEqual(event);
    expect(() => parseEvent(JSON.stringify({ ...event, data: { orderId: "nope" } }))).toThrow();
    expect(() => parseEvent(JSON.stringify({ ...event, type: "Unknown" }))).toThrow();
  });
});

describe("FakeGateway", () => {
  it("returns the first answer for a repeated idempotency key", async () => {
    const g = new FakeGateway(1000);
    const first = await g.charge({ idempotencyKey: "k1", customerId: "c", amountCents: 500 });
    const again = await g.charge({ idempotencyKey: "k1", customerId: "c", amountCents: 999_999 });
    expect(again).toEqual(first);
    expect((await g.charge({ idempotencyKey: "k2", customerId: "c", amountCents: 5000 })).ok).toBe(false);
    expect((await g.charge({ idempotencyKey: "k3", customerId: "blocked-x", amountCents: 1 })).reason).toBe(
      "Card declined",
    );
  });
});
