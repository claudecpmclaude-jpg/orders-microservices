import { z } from "zod";

const schema = z.object({
  DATABASE_URL: z.string().min(1),
  REDIS_URL: z.string().default("redis://localhost:6379"),
  PORT: z.coerce.number().int().default(3000),
  /** Prefix for schemas and streams, so several environments (or test runs) can share one Postgres/Redis. */
  NAMESPACE: z
    .string()
    .regex(/^[a-z][a-z0-9_]*$/)
    .default("shop"),
  LOG_LEVEL: z.string().default("info"),
});

export type BaseConfig = z.infer<typeof schema>;
export const loadConfig = (env: NodeJS.ProcessEnv = process.env): BaseConfig => schema.parse(env);
