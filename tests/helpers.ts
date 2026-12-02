import { randomUUID } from "node:crypto";
import Redis from "ioredis";
import { Queue } from "../src/queue";

// plain client for tests to look inside redis
export const redis = new Redis();

// every test gets its own queue name so tests don't see each other's jobs
export const uniqueName = () => `test-${randomUUID()}`;

export const key = (name: string, k: string) => `myq:${name}:${k}`;

// keep tests fast: no backoff, quick timers, small finished lists
export const makeQueue = (
  name = uniqueName(),
  options: ConstructorParameters<typeof Queue>[1] = {},
) =>
  new Queue(name, {
    backoff: 0,
    delayedInterval: 50,
    stallInterval: 0,
    removeCompletedJobs: 10,
    removeFailedJobs: 10,
    ...options,
  });

// poll until fn returns true, or fail after timeout ms
export const waitFor = async (
  fn: () => boolean | Promise<boolean>,
  timeout = 3000,
  label = "condition",
) => {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error(`timed out after ${timeout}ms waiting for ${label}`);
};

// remove every key a queue created
export const cleanup = async (name: string) => {
  const keys = await redis.keys(`myq:${name}:*`);
  if (keys.length) await redis.del(...keys);
};
