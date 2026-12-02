import Redis, { type RedisOptions as IORedisOptions } from "ioredis";

// ioredis options, without replyMapping: ioredis 6's own types for it clash
// between RedisOptions and its constructor, and myq doesn't use RESP3 replies
export type RedisOptions = Omit<IORedisOptions, "replyMapping">;

export const getClient = (options: RedisOptions = {}) => new Redis(options);
