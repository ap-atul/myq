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
  // base delay (ms) before a failed job is retried; doubles on every attempt
  // (1x, 2x, 4x, ...). 0 retries right away
  backoff: number;
  // how often (ms) to move delayed jobs whose time has come into waiting, so a
  // delayed job / retry runs up to this much later than asked
  delayedInterval: number;
  // how many completed job ids to keep in the success list, oldest are
  // removed first. their data is already deleted when they complete
  removeCompletedJobs: number;
  // how many failed jobs to keep (id in the failed list + data + attempt
  // count), oldest are removed first
  removeFailedJobs: number;
};
type PushOptions = {
  delay?: number; // ms to wait before the job may run
};

// max delayed jobs moved to waiting per promoteDelayed call
const PROMOTE_BATCH = 1000;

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

  // delayed promotion, heartbeat + stalled check timers, only started by process()
  private timers: ReturnType<typeof setInterval>[] = [];

  // one promise per worker loop, settles when the loop has stopped
  private loops: Promise<void>[] = [];

  // redis id of bclient's connection, so disconnect() can wake up its blmoves
  private bclientId?: number;

  // set once disconnect() is called, so calling it again waits on the same close
  private closing?: Promise<void>;

  constructor(name: string, options: Partial<QueueOptions> = {}) {
    this._name = name;
    this.options = {
      retryCount: 3,
      stallInterval: 5000,
      backoff: 1000,
      delayedInterval: 1000,
      removeCompletedJobs: 1000,
      removeFailedJobs: 5000,
      ...options,
    };
    // check options before connecting, so a bad option doesn't leave
    // connections open that keep the process alive
    if (!(this.options.delayedInterval > 0))
      throw new Error("myq: delayedInterval must be greater than 0");
    for (const opt of ["removeCompletedJobs", "removeFailedJobs"] as const) {
      const value = this.options[opt];
      if (!Number.isInteger(value) || value < 0)
        throw new Error(
          `myq: ${opt} must be an integer >= 0 (jobs to keep), got ${value}`,
        );
    }

    this.client = getClient();
    this.bclient = getClient();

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

  public async push(data: any, { delay = 0 }: PushOptions = {}) {
    if (!Number.isFinite(delay) || delay < 0)
      throw new Error(`myq: delay must be a positive number, got ${delay}`);

    const id = (await this._runScript(
      "addJob",
      [
        this._getKey("jobid"),
        this._getKey("jobs"),
        this._getKey("waiting"),
        this._getKey("delayed"),
      ],
      [JSON.stringify(data), Math.floor(delay)],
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
        this._getKey("delayed"),
      ],
      [
        id,
        success ? "1" : "0",
        this.options.retryCount,
        this.options.backoff,
        this.cb ? "1" : "0", // don't take another job if we are shutting down
        this.options.removeCompletedJobs,
        this.options.removeFailedJobs,
      ],
    )) as RawJob | null;
  }

  // put a job we took but never started back at the front of waiting
  private async _requeue(id: string) {
    await this._runScript(
      "requeueJob",
      [
        this._getKey("running"),
        this._getKey("waiting"),
        this._getKey("stalling"),
      ],
      [id],
    );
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
        this._getKey("delayed"),
        this._getKey("jobs"),
      ],
      [
        this.options.stallInterval,
        this.options.retryCount,
        this.options.backoff,
        this.options.removeFailedJobs,
      ],
    )) as number;
    if (recovered > 0)
      console.log(`myq: recovered ${recovered} stalled job(s)`);
  }

  // move delayed jobs that are due into waiting; every worker runs this, the
  // script is atomic so each job still moves once. loops while batches are full
  private async _promoteDelayed() {
    let moved: number;
    do {
      moved = (await this._runScript(
        "promoteDelayed",
        [this._getKey("delayed"), this._getKey("waiting")],
        [PROMOTE_BATCH],
      )) as number;
    } while (moved === PROMOTE_BATCH && this.cb);
  }

  private _startTimers() {
    const run = (fn: () => Promise<void>, name: string) => () =>
      fn.call(this).catch((e) => console.log(`error: ${name}`, e));

    const promote = run(this._promoteDelayed, "promote delayed");
    this.timers.push(setInterval(promote, this.options.delayedInterval));
    promote();

    const interval = this.options.stallInterval;
    if (interval <= 0) return;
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
        const current: RawJob | null = next ?? (await this._waitForJob());
        next = null;
        // null = disconnect() woke up our blmove
        if (!current) continue;
        // got a job just as disconnect() was called: don't start it
        if (!this.cb) next = current;
        else next = await this._runJob(this.cb, current);
      } catch (e) {
        if (!this.cb) break; // disconnected while waiting
        console.log("error: worker loop", e);
        next = null;
        await new Promise((r) => setTimeout(r, 1000)); // simple backoff
      }
    }

    if (next) {
      await this._requeue(next[0]).catch((e) =>
        console.log("error: requeue job", next?.[0], e),
      );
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
    // sent on bclient before any blmove, so it can't get stuck behind one
    const id = await this.bclient.client("ID");
    if (!this.cb) return; // disconnect() was called meanwhile
    this.bclientId = id;
    this._startTimers();
    for (let i = 0; i < concurrency; i++) this.loops.push(this._loop());
  }

  // stops taking new jobs and waits for the running ones to finish before
  // closing the connections. jobs that were taken but not started yet go back
  // to waiting. a job that never finishes keeps disconnect() waiting forever
  public disconnect() {
    this.closing ??= this._close();
    return this.closing;
  }

  private async _close() {
    this.cb = null; // loops stop after their current job

    // idle loops sit in blmove: wake them up with CLIENT UNBLOCK, which makes
    // blmove return null without moving anything, so no job can get lost on
    // the way. bclient runs its blmoves one at a time, so keep unblocking until
    // every loop has stopped. heartbeats keep running so the stalled check
    // won't take back a job that is still finishing
    let stopped = false;
    const loops = Promise.all(this.loops).then(() => (stopped = true));
    while (!stopped) {
      if (this.bclientId !== undefined)
        await this.client.client("UNBLOCK", this.bclientId);
      await Promise.race([loops, new Promise((r) => setTimeout(r, 50))]);
    }

    this.timers.forEach(clearInterval);
    this.timers = [];
    // let script loading finish first, so a timer that already started
    // doesn't run into a closed connection
    await this.scripts.catch(() => {});
    await this.client.quit();
    this.bclient.disconnect();
  }
}
