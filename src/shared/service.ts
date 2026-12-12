import { Redis } from "ioredis";
import type { FastifyInstance } from "fastify";
import { createPool, ensureSchema, type Pool } from "./db.js";
import { OutboxRelay } from "./outbox.js";
import { StreamConsumer, type Handler } from "./consumer.js";
import { streams } from "./events.js";
import type { BaseConfig } from "./config.js";
import { createLogger, type Logger } from "./logger.js";

export interface ServiceContext {
  pool: Pool;
  redis: Redis;
  schema: string;
  streams: ReturnType<typeof streams>;
  log: Logger;
}

export interface ServiceDefinition {
  name: string;
  ddl: string;
  /** Streams this service listens to. */
  subscribes: (s: ReturnType<typeof streams>) => string[];
  handler: (ctx: ServiceContext) => Handler;
  http: (ctx: ServiceContext) => FastifyInstance;
}

export interface RunningService {
  ctx: ServiceContext;
  app: FastifyInstance;
  relay: OutboxRelay;
  consumer: StreamConsumer;
  /** Starts the consumer and the relay (HTTP is started separately with `listen`). */
  start(): void;
  stop(): Promise<void>;
}

/** Wires a service: its own schema, an outbox relay, a stream consumer and an HTTP app. */
export async function createService(
  def: ServiceDefinition,
  config: BaseConfig,
  opts: { relay?: boolean; instance?: string } = {},
): Promise<RunningService> {
  const log = createLogger(def.name, config.LOG_LEVEL);
  const pool = createPool(config.DATABASE_URL);
  const redis = new Redis(config.REDIS_URL, { maxRetriesPerRequest: null });
  const schema = `${config.NAMESPACE}_${def.name}`;
  const ctx: ServiceContext = { pool, redis, schema, streams: streams(config.NAMESPACE), log };

  await ensureSchema(pool, schema, def.ddl);
  const relay = new OutboxRelay(pool, redis, schema, log);
  const consumer = new StreamConsumer(
    redis,
    {
      group: def.name,
      consumer: `${def.name}-${opts.instance ?? process.pid}`,
      streams: def.subscribes(ctx.streams),
      deadLetterStream: ctx.streams.deadLetter,
      retryAfterMs: 300,
    },
    def.handler(ctx),
    log,
  );
  await consumer.init();
  const app = def.http(ctx);

  return {
    ctx,
    app,
    relay,
    consumer,
    start() {
      consumer.start();
      if (opts.relay !== false) relay.start();
    },
    async stop() {
      relay.stop();
      await consumer.stop();
      await app.close();
      redis.disconnect();
      await pool.end();
    },
  };
}
