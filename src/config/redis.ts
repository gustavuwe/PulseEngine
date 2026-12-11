import { Redis } from "ioredis";
import { env } from "./env.js";

export const redis = new Redis({
  host: env.REDIS_HOST || 'redis',
  port: Number(env.REDIS_PORT) || 6379,
});