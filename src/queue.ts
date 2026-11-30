import type { Redis } from "ioredis";
import { Job } from "./job";
import { getClient } from "./redis";

type JobCallback = (job: Job) => boolean | Promise<boolean>;

// the main queue class holding jobs, and overall options
// waiting = jobs first go into this list
// running = jobs that are running, doing work
// completed = all work done
export class Queue {
  private PREFIX = "myq";
  private _name = "myq";

  private cb?: JobCallback | null;

  // redis client to push new jobs, does not do blocking commands
  private client: Redis;

  // blocking client responsible for pulling data from queue,
  // we can;t use the same redis connection as we cannot run
  // blocking commands and make new jobs wait
  private bclient: Redis;

  constructor(name: string) {
    // todo: connect redis
    this._name = name;
    this.client = getClient();
    this.bclient = getClient();
  }

  private _getKey(key: string) {
    return `${this.PREFIX}:${this._name}:${key}`;
  }

  public async push(data: any) {
    const job = new Job(data);
    await this.client.set(this._getKey(job.id), JSON.stringify(job));
    await this.client.lpush(this._getKey("waiting"), job.id);
    return job;
  }

  public async getJobById(id: string) {
    return this.client.get(this._getKey(id));
  }

  public async deleteJobData(id: string) {
    return this.client.del(this._getKey(id));
  }

  private async _readJob() {
    if (!this.cb) return;

    // wait for job
    const jobId = await this.bclient.blmove(
      this._getKey("waiting"),
      this._getKey("running"),
      "RIGHT",
      "LEFT",
      0,
    );

    if (!jobId) return;

    // read job data
    const job = await this.getJobById(jobId);
    if (!job) {
      console.log("error: job data missing for id", jobId);
      return;
    }

    // do work
    const success = await this.cb(JSON.parse(job) as Job);

    // when work is done, push job into success or failed list
    if (success) await this.deleteJobData(jobId);
    const source = this._getKey("running");
    const dest = success ? this._getKey("success") : this._getKey("failed");
    await this.bclient.brpoplpush(source, dest, 1);
  }

  public async process(fn: JobCallback) {
    this.cb = fn;
    this._readJob().finally(() => {
      console.log("re-running job look up");
      setImmediate(this.process.bind(this), fn);
    });
  }

  public async disconnect() {
    this.client.disconnect();
    this.bclient.disconnect();
  }
}
