import { randomUUID } from "node:crypto";
import { Redis } from "ioredis";
import pg from "pg";
import { createService, type RunningService } from "../src/shared/service.js";
import { ordersService } from "../src/services/orders/service.js";
import { inventoryService } from "../src/services/inventory/service.js";
import { makePaymentsService } from "../src/services/payments/service.js";
import { FakeGateway } from "../src/services/payments/gateway.js";
import type { BaseConfig } from "../src/shared/config.js";

export const DATABASE_URL =
  process.env.TEST_DATABASE_URL ?? "postgresql://postgres:postgres@localhost:5432/orders_test";
export const REDIS_URL = process.env.TEST_REDIS_URL ?? "redis://localhost:6379";

export interface System {
  ns: string;
  orders: RunningService;
  inventory: RunningService;
  payments: RunningService;
  extra: RunningService[];
  gateway: FakeGateway;
  stop(): Promise<void>;
}

/** Boots the three services in-process against real Postgres and Redis, isolated by a fresh namespace. */
export async function startSystem(
  opts: { relay?: boolean; inventoryReplicas?: number } = {},
): Promise<System> {
  const ns = `t_${randomUUID().slice(0, 8)}`;
  const config: BaseConfig = { DATABASE_URL, REDIS_URL, PORT: 0, NAMESPACE: ns, LOG_LEVEL: "silent" };
  const gateway = new FakeGateway(100_000);
  const orders = await createService(ordersService, config, opts);
  const inventory = await createService(inventoryService, config, opts);
  const payments = await createService(makePaymentsService(gateway), config, opts);
  // Extra inventory instances join the same consumer group, so events are spread across them.
  const extra: RunningService[] = [];
  for (let i = 1; i < (opts.inventoryReplicas ?? 1); i++) {
    extra.push(await createService(inventoryService, config, { ...opts, instance: `replica-${i}` }));
  }
  for (const s of [orders, inventory, payments, ...extra]) s.start();

  return {
    ns,
    orders,
    inventory,
    payments,
    gateway,
    extra,
    async stop() {
      for (const s of [orders, inventory, payments, ...extra]) await s.stop();
      const db = new pg.Client({ connectionString: DATABASE_URL });
      await db.connect();
      for (const name of ["orders", "inventory", "payments"])
        await db.query(`DROP SCHEMA IF EXISTS ${ns}_${name} CASCADE`);
      await db.end();
      const redis = new Redis(REDIS_URL);
      const keys = await redis.keys(`${ns}:*`);
      if (keys.length) await redis.del(...keys);
      redis.disconnect();
    },
  };
}

export async function eventually<T>(
  fn: () => Promise<T>,
  check: (v: T) => boolean,
  timeoutMs = 8000,
): Promise<T> {
  const start = Date.now();
  for (;;) {
    const value = await fn();
    if (check(value)) return value;
    if (Date.now() - start > timeoutMs)
      throw new Error(`condition not met in ${timeoutMs}ms; last value: ${JSON.stringify(value)}`);
    await new Promise((r) => setTimeout(r, 25));
  }
}

export async function seed(sys: System, products: Record<string, { price: number; stock: number }>) {
  for (const [sku, p] of Object.entries(products)) {
    await sys.orders.app.inject({ method: "PUT", url: `/products/${sku}`, payload: { priceCents: p.price } });
    await sys.inventory.app.inject({ method: "PUT", url: `/stock/${sku}`, payload: { available: p.stock } });
  }
}

export async function placeOrder(sys: System, body: unknown, key = randomUUID()) {
  return sys.orders.app.inject({
    method: "POST",
    url: "/orders",
    headers: { "idempotency-key": key },
    payload: body as object,
  });
}

export async function getOrder(
  sys: System,
  id: string,
): Promise<{ id: string; status: string; reason: string | null; totalCents: number }> {
  return (await sys.orders.app.inject({ method: "GET", url: `/orders/${id}` })).json();
}

export async function stockOf(sys: System, sku: string): Promise<number> {
  return (await sys.inventory.app.inject({ method: "GET", url: `/stock/${sku}` })).json().available;
}

export const settled = (o: { status: string }) => o.status === "CONFIRMED" || o.status === "CANCELLED";
