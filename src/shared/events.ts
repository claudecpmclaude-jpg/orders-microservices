import { randomUUID } from "node:crypto";
import { z } from "zod";

const item = z.object({ sku: z.string().min(1), qty: z.number().int().positive() });

/** All events that cross service boundaries. Each one is validated when it is read. */
export const eventSchemas = {
  OrderPlaced: z.object({ orderId: z.string().uuid(), items: z.array(item).min(1) }),
  OrderCancelled: z.object({ orderId: z.string().uuid(), reason: z.string() }),
  PaymentRequested: z.object({
    orderId: z.string().uuid(),
    customerId: z.string(),
    amountCents: z.number().int().positive(),
  }),
  StockReserved: z.object({ orderId: z.string().uuid() }),
  StockRejected: z.object({ orderId: z.string().uuid(), reason: z.string() }),
  PaymentSucceeded: z.object({ orderId: z.string().uuid(), paymentId: z.string() }),
  PaymentFailed: z.object({ orderId: z.string().uuid(), reason: z.string() }),
} as const;

export type EventType = keyof typeof eventSchemas;
export type EventData<T extends EventType> = z.infer<(typeof eventSchemas)[T]>;

export interface Envelope<T extends EventType = EventType> {
  id: string;
  type: T;
  occurredAt: string;
  /** Ties every event of one order together in the logs. */
  correlationId: string;
  data: EventData<T>;
}

export function makeEvent<T extends EventType>(
  type: T,
  data: EventData<T>,
  correlationId: string,
): Envelope<T> {
  return {
    id: randomUUID(),
    type,
    occurredAt: new Date().toISOString(),
    correlationId,
    data: eventSchemas[type].parse(data) as EventData<T>,
  };
}

const envelopeSchema = z.object({
  id: z.string().uuid(),
  type: z.enum(Object.keys(eventSchemas) as [EventType, ...EventType[]]),
  occurredAt: z.string(),
  correlationId: z.string(),
  data: z.unknown(),
});

export function parseEvent(raw: string): Envelope {
  const env = envelopeSchema.parse(JSON.parse(raw));
  const data = eventSchemas[env.type].parse(env.data);
  return { ...env, data } as Envelope;
}

export const streams = (ns: string) => ({
  orders: `${ns}:orders.events`,
  inventory: `${ns}:inventory.events`,
  payments: `${ns}:payments.events`,
  deadLetter: `${ns}:dead-letter`,
});
