import Redis from "ioredis";

export const getClient = () => new Redis();
