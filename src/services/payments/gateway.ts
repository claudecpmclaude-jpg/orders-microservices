export interface ChargeResult {
  ok: boolean;
  paymentId?: string;
  reason?: string;
}

/** Port for a card processor. The idempotency key makes retries safe. */
export interface PaymentGateway {
  charge(input: { idempotencyKey: string; customerId: string; amountCents: number }): Promise<ChargeResult>;
}

/**
 * Stand-in for a real processor, with deterministic rules so the failure path
 * can be demoed and tested: amounts above the limit and customers whose id
 * starts with "blocked" are declined. Like real processors, it remembers
 * idempotency keys and returns the first answer for a repeated key.
 */
export class FakeGateway implements PaymentGateway {
  readonly calls: string[] = [];
  private results = new Map<string, ChargeResult>();
  constructor(private limitCents = 1_000_000) {}

  async charge({
    idempotencyKey,
    customerId,
    amountCents,
  }: {
    idempotencyKey: string;
    customerId: string;
    amountCents: number;
  }): Promise<ChargeResult> {
    this.calls.push(idempotencyKey);
    const previous = this.results.get(idempotencyKey);
    if (previous) return previous;
    let result: ChargeResult;
    if (customerId.startsWith("blocked")) result = { ok: false, reason: "Card declined" };
    else if (amountCents > this.limitCents) result = { ok: false, reason: "Amount over card limit" };
    else result = { ok: true, paymentId: `pay_${idempotencyKey.slice(0, 8)}` };
    this.results.set(idempotencyKey, result);
    return result;
  }
}
