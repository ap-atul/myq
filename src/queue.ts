import type { Redis } from "ioredis";
import { Job } from "./job";
import { getClient } from "./redis";

// the main queue class holding jobs, and overall options
export class Queue {
  private PREFIX = "myq";
  private _name = "myq";
  private client: Redis;

  constructor(name: string) {
    // todo: connect redis
    console.log("hi");
    this._name = name;
    this.client = getClient();
  }

  private _getKey(key: string) {
    return `${this.PREFIX}:${this._name}:${key}`;
  }

  public async push(data: any) {
    // todo: put into redis
    const job = new Job(data);
    this.client.lpush(this._getKey("waiting"), job.id);
    this.client.set(this._getKey(job.id), JSON.stringify(job));
    return job;
  }

  public async getJobById(id: string) {
    return this.client.get(this._getKey(id));
  }

  public async deleteJobData(id: string) {
    return this.client.del(this._getKey(id));
  }

  public async process(fn: Function) {
    const job = {};
    return fn(job);
  }

  public async disconnect() {
    this.client.disconnect();
  }
}
