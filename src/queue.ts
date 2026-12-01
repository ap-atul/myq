import type { Redis } from "ioredis";
import { Job } from "./job";
import { getClient } from "./redis";
import { exec } from "child_process";

type JobCallback = (job: Job) => boolean | Promise<boolean>;
type QueueOptions = {
  retryCount: number; // no of times a job can be retried
};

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

  private options: QueueOptions;

  constructor(name: string) {
    // todo: connect redis
    this._name = name;
    this.client = getClient();
    this.bclient = getClient();
    this.options = {
      retryCount: 3,
    };
  }

  private _getKey(key: string) {
    return `${this.PREFIX}:${this._name}:${key}`;
  }

  public async push(data: any) {
    const job = new Job(data);
    await this.client
      .multi()
      .set(this._getKey(job.id), JSON.stringify(job))
      .lpush(this._getKey("waiting"), job.id)
      .exec();
    return job;
  }

  public async getJobById(id: string) {
    return this.client.get(this._getKey(id));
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
    let success: boolean;
    const parsed = JSON.parse(job) as Job;
    try {
      success = await this.cb(parsed);
    } catch (e) {
      console.log("error: job failed", e);
      success = false;
    }

    const runningList = this._getKey("running");
    const waitingList = this._getKey("waiting");
    const successList = this._getKey("success");
    const failedList = this._getKey("failed");

    // when work is done, push job into success or failed list
    if (success) {
      await this.client
        .multi()
        .lrem(runningList, 1, jobId)
        .lpush(successList, jobId)
        .del(this._getKey(jobId)) // delete job data
        .exec();
      return;
    }

    parsed.attempts = (parsed.attempts ?? 0) + 1;
    const canRetry = parsed.attempts <= this.options.retryCount;

    // for failed case
    await this.client
      .multi()
      .set(this._getKey(jobId), JSON.stringify(parsed))
      .lrem(runningList, 1, jobId)
      .lpush(canRetry ? waitingList : failedList, jobId)
      .exec();
  }

  public async process(fn: JobCallback) {
    this.cb = fn;
    this._readJob()
      .then(() => {
        setImmediate(this.process.bind(this), fn);
      })
      .catch((e) => {
        console.log("error: worker loop", e);
        setTimeout(() => this.process.bind(fn), 1000); // simple backoff
      });
  }

  public async disconnect() {
    this.client.disconnect();
    this.bclient.disconnect();
  }
}
