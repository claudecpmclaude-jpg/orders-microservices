import { pino } from "pino";

export type Logger = pino.Logger;
export const createLogger = (service: string, level = "info"): Logger => pino({ name: service, level });
