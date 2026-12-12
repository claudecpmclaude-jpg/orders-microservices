import type { Redis } from "ioredis";
import { parseEvent, type Envelope } from "./events.js";
import type { Logger } from "./logger.js";

export type Handler = (event: Envelope) => Promise<void>;

export interface ConsumerOptions {
  group: string;
  consumer: string;
  streams: string[];
  deadLetterStream: string;
  /** A message that failed this many times goes to the dead-letter stream. */
  maxDeliveries?: number;
  /** How long a failed (unacknowledged) message waits before it is retried. */
  retryAfterMs?: number;
  blockMs?: number;
}

type StreamReply = [stream: string, entries: [id: string, fields: string[]][]][] | null;

/**
 * Reads Redis Streams through a consumer group. A message is acknowledged only
 * after its handler succeeds; failures stay pending and are retried, and after
 * `maxDeliveries` they are parked in a dead-letter stream instead of blocking
 * the queue forever.
 */
export class StreamConsumer {
  private running = false;
  private loop: Promise<void> | null = null;
  private readonly conn: Redis;
  private readonly maxDeliveries: number;
  private readonly retryAfterMs: number;
  private readonly blockMs: number;

  constructor(
    redis: Redis,
    private opts: ConsumerOptions,
    private handler: Handler,
    private log: Logger,
  ) {
    // Blocking reads need their own connection.
    this.conn = redis.duplicate();
    this.maxDeliveries = opts.maxDeliveries ?? 5;
    this.retryAfterMs = opts.retryAfterMs ?? 1000;
    this.blockMs = opts.blockMs ?? 200;
  }

  async init(): Promise<void> {
    for (const stream of this.opts.streams) {
      try {
        // "0" so events published before this service first started are not missed.
        await this.conn.xgroup("CREATE", stream, this.opts.group, "0", "MKSTREAM");
      } catch (err) {
        if (!String(err).includes("BUSYGROUP")) throw err;
      }
    }
  }

  start(): void {
    this.running = true;
    this.loop = this.run();
  }

  async stop(): Promise<void> {
    this.running = false;
    await this.loop;
    this.conn.disconnect();
  }

  private async run(): Promise<void> {
    while (this.running) {
      try {
        await this.retryStale();
        const reply = (await this.conn.xreadgroup(
          "GROUP",
          this.opts.group,
          this.opts.consumer,
          "COUNT",
          20,
          "BLOCK",
          this.blockMs,
          "STREAMS",
          ...this.opts.streams,
          ...this.opts.streams.map(() => ">"),
        )) as StreamReply;
        for (const [stream, entries] of reply ?? []) {
          for (const [id, fields] of entries) await this.process(stream, id, fields);
        }
      } catch (err) {
        if (this.running) this.log.error({ err }, "consumer loop error");
        await new Promise((r) => setTimeout(r, 100));
      }
    }
  }

  private async process(stream: string, id: string, fields: string[]): Promise<void> {
    const raw = fields[fields.indexOf("event") + 1] ?? "";
    let event: Envelope;
    try {
      event = parseEvent(raw);
    } catch (err) {
      // A malformed message will never succeed: park it straight away.
      await this.deadLetter(stream, id, raw, `invalid event: ${String(err)}`);
      return;
    }
    try {
      await this.handler(event);
      await this.conn.xack(stream, this.opts.group, id);
    } catch (err) {
      this.log.warn(
        { err, eventId: event.id, type: event.type, correlationId: event.correlationId },
        "handler failed, will retry",
      );
    }
  }

  /** Re-delivers messages that failed earlier (or whose consumer crashed). */
  private async retryStale(): Promise<void> {
    for (const stream of this.opts.streams) {
      const pending = (await this.conn.xpending(
        stream,
        this.opts.group,
        "IDLE",
        this.retryAfterMs,
        "-",
        "+",
        20,
      )) as [id: string, consumer: string, idleMs: number, deliveries: number][];
      for (const [id, , , deliveries] of pending) {
        const claimed = (await this.conn.xclaim(
          stream,
          this.opts.group,
          this.opts.consumer,
          this.retryAfterMs,
          id,
        )) as [string, string[]][];
        const entry = claimed[0];
        if (!entry) continue;
        const fields = entry[1];
        if (deliveries >= this.maxDeliveries) {
          await this.deadLetter(
            stream,
            id,
            fields[fields.indexOf("event") + 1] ?? "",
            `failed ${deliveries} times`,
          );
        } else {
          await this.process(stream, id, fields);
        }
      }
    }
  }

  private async deadLetter(stream: string, id: string, raw: string, reason: string): Promise<void> {
    await this.conn.xadd(
      this.opts.deadLetterStream,
      "*",
      "stream",
      stream,
      "id",
      id,
      "group",
      this.opts.group,
      "reason",
      reason,
      "event",
      raw,
    );
    await this.conn.xack(stream, this.opts.group, id);
    this.log.error({ stream, id, reason }, "message moved to dead-letter stream");
  }
}
