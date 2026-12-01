import type { Redis } from "ioredis";
import { loadScripts, type Scripts } from "./core";
import { Job } from "./job";
import { getClient } from "./redis";

type JobCallback = (job: Job) => boolean | Promise<boolean>;
// [id, json data, failed attempts] as read from redis
type RawJob = [string, string, string];
type QueueOptions = {
  retryCount: number; // no of times a job can be retried
  // how often (ms) to look for jobs whose worker died; a stalled job is
  // recovered within 1-2 intervals. 0 turns stalled job recovery off
  stallInterval: number;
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

  // shas + sources of the lua scripts, resolved once SCRIPT LOAD finishes
  private scripts: Promise<Scripts>;

  // ids of jobs this process is working on right now, sent in each heartbeat
  private active = new Set<string>();

  // heartbeat + stalled check timers, only started by process()
  private timers: ReturnType<typeof setInterval>[] = [];

  constructor(name: string, options: Partial<QueueOptions> = {}) {
    // todo: connect redis
    this._name = name;
    this.client = getClient();
    this.bclient = getClient();
    this.options = {
      retryCount: 3,
      stallInterval: 5000,
      ...options,
    };

    this.scripts = loadScripts(this.client);
    // avoid an unhandled rejection if redis is down at startup; push() will surface it
    this.scripts.catch(() => {});
    this.client.on("error", (err) => console.log("REDIS-ERROR: ", err));
  }

  private _getKey(key: string) {
    return `${this.PREFIX}:${this._name}:${key}`;
  }

  // run a loaded script by its sha; if redis lost its script cache
  // (restart, SCRIPT FLUSH) fall back to EVAL, which also re-caches it
  private async _runScript(
    name: string,
    keys: string[],
    args: (string | number)[],
  ) {
    const { shas, scripts } = await this.scripts;
    const sha = shas[name];
    if (!sha) throw new Error(`myq: unknown script ${name}`);
    try {
      return await this.client.evalsha(sha, keys.length, ...keys, ...args);
    } catch (e) {
      if (!(e instanceof Error) || !e.message.startsWith("NOSCRIPT")) throw e;
      const lua = scripts[name];
      if (!sha || !lua) throw new Error(`myq: unknown script ${name}`);
      return this.client.eval(lua, keys.length, ...keys, ...args);
    }
  }

  public async push(data: any) {
    const id = (await this._runScript(
      "addJob",
      [this._getKey("jobid"), this._getKey("jobs"), this._getKey("waiting")],
      [JSON.stringify(data)],
    )) as string;

    const job = new Job(id, data);
    return job;
  }

  public async getJobById(id: string) {
    return this.client.hget(this._getKey("jobs"), id);
  }

  // blocking path: only used when the waiting list is empty
  private async _waitForJob(): Promise<RawJob | null> {
    const id = await this.bclient.blmove(
      this._getKey("waiting"),
      this._getKey("running"),
      "RIGHT",
      "LEFT",
      0,
    );
    if (!id) return null;

    const [data, attempts] = await Promise.all([
      this.client.hget(this._getKey("jobs"), id),
      this.client.hget(this._getKey("attempts"), id),
    ]);
    return [id, data ?? "", attempts ?? "0"];
  }

  // runs one job, records the result and returns the next waiting job (if any)
  // in the same round trip
  private async _runJob(
    cb: JobCallback,
    [id, data, attempts]: RawJob,
  ): Promise<RawJob | null> {
    this.active.add(id);
    try {
      return await this._doJob(cb, id, data, attempts);
    } finally {
      this.active.delete(id);
    }
  }

  private async _doJob(
    cb: JobCallback,
    id: string,
    data: string,
    attempts: string,
  ): Promise<RawJob | null> {
    let success = false;
    if (!data) {
      console.log("error: job data missing for id", id);
    } else {
      const job = new Job(id, JSON.parse(data));
      job.attempts = Number(attempts);
      try {
        success = await cb(job);
      } catch (e) {
        console.log("error: job failed", e);
      }
    }

    return (await this._runScript(
      "completeJob",
      [
        this._getKey("running"),
        this._getKey("waiting"),
        this._getKey("success"),
        this._getKey("failed"),
        this._getKey("jobs"),
        this._getKey("attempts"),
        this._getKey("stalling"),
      ],
      [id, success ? "1" : "0", this.options.retryCount],
    )) as RawJob | null;
  }

  // tell the stalled check that our active jobs are still alive
  private async _heartbeat() {
    if (!this.active.size) return;
    await this.client.srem(this._getKey("stalling"), ...this.active);
  }

  // recover jobs whose worker died; only one worker runs it per interval
  private async _checkStalled() {
    const recovered = (await this._runScript(
      "checkStalled",
      [
        this._getKey("running"),
        this._getKey("waiting"),
        this._getKey("failed"),
        this._getKey("stalling"),
        this._getKey("attempts"),
        this._getKey("stallCheck"),
      ],
      [this.options.stallInterval, this.options.retryCount],
    )) as number;
    if (recovered > 0)
      console.log(`myq: recovered ${recovered} stalled job(s)`);
  }

  private _startStallTimers() {
    const interval = this.options.stallInterval;
    if (interval <= 0) return;

    const run = (fn: () => Promise<void>, name: string) => () =>
      fn.call(this).catch((e) => console.log(`error: ${name}`, e));
    const heartbeat = run(this._heartbeat, "heartbeat");
    const check = run(this._checkStalled, "stalled check");

    // heartbeat twice per interval so every live job is claimed between checks
    this.timers.push(setInterval(heartbeat, interval / 2));
    this.timers.push(setInterval(check, interval));
    check(); // pick up jobs left behind by a crashed worker right away
  }

  private async _loop() {
    let next: RawJob | null = null;
    while (this.cb) {
      try {
        const current = next ?? (await this._waitForJob());
        next = null;
        if (current && this.cb) next = await this._runJob(this.cb, current);
      } catch (e) {
        if (!this.cb) return; // disconnected while waiting
        console.log("error: worker loop", e);
        next = null;
        await new Promise((r) => setTimeout(r, 1000)); // simple backoff
      }
    }
  }

  // concurrency = how many jobs run at the same time. each slot is its own
  // worker loop; they share bclient, so while the queue is idle their blmoves
  // queue up on it and get served one by one as jobs arrive
  public async process(fn: JobCallback, concurrency = 1) {
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new Error(
        `myq: concurrency must be a positive integer, got ${concurrency}`,
      );
    }
    if (this.cb)
      throw new Error("myq: process() already called for this queue");

    this.cb = fn;
    this._startStallTimers();
    for (let i = 0; i < concurrency; i++) this._loop();
  }

  public async disconnect() {
    this.cb = null; // stop the worker loop
    this.timers.forEach(clearInterval);
    this.timers = [];
    await this.client.quit();
    this.bclient.disconnect();
  }
}
