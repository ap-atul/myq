import { randomUUID } from "node:crypto";
import type { Redis } from "ioredis";
import { loadScripts, type Scripts } from "./core";
import { Job } from "./job";
import { getClient, type RedisOptions } from "./redis";

// a job succeeds when the callback returns (or its promise resolves), whatever
// it returns; it fails when it throws (or its promise rejects)
type JobCallback = (job: Job) => unknown;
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
  // ioredis options (host, port, password, db, tls, ...) used for both of the
  // queue's connections. defaults to localhost:6379
  redis: RedisOptions;
};
type KeyName =
  | "jobid"
  | "jobs"
  | "waiting"
  | "delayed"
  | "running"
  | "success"
  | "failed"
  | "attempts"
  | "stalling"
  | "stallCheck"
  | "errors";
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

  // shas + sources of the lua scripts, read from disk
  private scripts: Promise<Scripts>;

  // SCRIPT LOADs in flight after a NOSCRIPT, so a burst of calls that all hit
  // NOSCRIPT (e.g. after a redis restart) loads each script once
  private reloading = new Map<string, Promise<unknown>>();

  // ids of jobs this process is working on right now, sent in each heartbeat
  private active = new Set<string>();

  // delayed promotion, heartbeat + stalled check timers, only started by process()
  private timers: ReturnType<typeof setInterval>[] = [];

  // one promise per worker loop, settles when the loop has stopped
  private loops: Promise<void>[] = [];

  // connection name of bclient, so disconnect() can find it in CLIENT LIST and
  // wake up its blmoves. a name instead of the connection id because the id
  // changes on every reconnect, ioredis sets the name again each time
  private bclientName: string;

  // set once disconnect() is called, so calling it again waits on the same close
  private closing?: Promise<void>;

  // everything below is built once in the constructor instead of on every
  // call: on the hot path (push + one completeJob per job) the key strings,
  // arrays and number -> string conversions were a good part of the cpu time
  // and garbage per job

  // redis key of each list / set / hash of this queue
  private keys: Record<KeyName, string>;
  // KEYS of the two scripts that run for every job: just the key prefix, the
  // scripts build the key names from it (see addJob.lua)
  private hotKeys: string[];
  // options passed as script args on every job, as strings
  private args: Record<
    "retryCount" | "backoff" | "removeCompletedJobs" | "removeFailedJobs",
    string
  >;
  // this.scripts once it has resolved, so script calls don't wait on it again
  private loaded?: Scripts;

  constructor(name: string, options: Partial<QueueOptions> = {}) {
    this._name = name;
    this.options = {
      retryCount: 3,
      stallInterval: 5000,
      backoff: 1000,
      delayedInterval: 1000,
      removeCompletedJobs: 1000,
      removeFailedJobs: 5000,
      redis: {},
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

    const prefix = `${this.PREFIX}:${this._name}:`;
    const key = (k: KeyName) => prefix + k;
    this.keys = {
      jobid: key("jobid"),
      jobs: key("jobs"),
      waiting: key("waiting"),
      delayed: key("delayed"),
      running: key("running"),
      success: key("success"),
      failed: key("failed"),
      attempts: key("attempts"),
      stalling: key("stalling"),
      stallCheck: key("stallCheck"),
      errors: key("errors"),
    };
    this.hotKeys = [prefix];
    const o = this.options;
    this.args = {
      retryCount: String(o.retryCount),
      backoff: String(o.backoff),
      removeCompletedJobs: String(o.removeCompletedJobs),
      removeFailedJobs: String(o.removeFailedJobs),
    };

    const redis = this.options.redis;
    this.bclientName = `${redis.connectionName ?? "myq"}:blocking:${randomUUID()}`;
    this.client = getClient(redis);
    this.bclient = getClient({ ...redis, connectionName: this.bclientName });
    // ioredis reconnects on its own; without a listener it prints its own warning
    for (const c of [this.client, this.bclient])
      c.on("error", (err) => console.log("REDIS-ERROR: ", err.message));

    this.scripts = loadScripts();
    // load them into redis now, so the first EVALSHAs don't all get NOSCRIPT.
    // these go out before any EVALSHA, since every script call waits on
    // this.scripts first. nothing waits on the load itself: if it fails (redis
    // down at startup) the NOSCRIPT path loads them later. also avoids an
    // unhandled rejection if the files are missing; push() will surface that
    this.scripts
      .then(({ scripts }) =>
        Promise.all(
          Object.values(scripts).map((lua) => this.client.script("LOAD", lua)),
        ),
      )
      .catch(() => {});
  }

  // error saved for a job that moved to failed, null if there is none
  public async getJobError(id: string) {
    return this.client.hget(this.keys.errors, id);
  }


  // run a script by its sha; if redis doesn't have it (restart, SCRIPT FLUSH,
  // or the load at startup failed) load it once and run it again
  private async _runScript(
    name: string,
    keys: string[],
    args: (string | number)[],
  ) {
    const { shas, scripts } = this.loaded ?? (this.loaded = await this.scripts);
    const sha = shas[name];
    const lua = scripts[name];
    if (!sha || !lua) throw new Error(`myq: unknown script ${name}`);
    try {
      return await this.client.evalsha(sha, keys.length, ...keys, ...args);
    } catch (e) {
      if (!(e instanceof Error) || !e.message.startsWith("NOSCRIPT")) throw e;
      let load = this.reloading.get(name);
      if (!load) {
        load = this.client
          .script("LOAD", lua)
          .finally(() => this.reloading.delete(name));
        this.reloading.set(name, load);
      }
      await load;
      return this.client.evalsha(sha, keys.length, ...keys, ...args);
    }
  }

  public async push(data: any, { delay = 0 }: PushOptions = {}) {
    if (!Number.isFinite(delay) || delay < 0)
      throw new Error(`myq: delay must be a positive number, got ${delay}`);

    const id = (await this._runScript(
      "addJob",
      this.hotKeys,
      [JSON.stringify(data), Math.floor(delay)],
    )) as string;

    const job = new Job(id, data);
    return job;
  }

  public async getJobById(id: string) {
    return this.client.hget(this.keys.jobs, id);
  }

  // blocking path: only used when the waiting list is empty
  private async _waitForJob(): Promise<RawJob | null> {
    const id = await this.bclient.blmove(
      this.keys.waiting,
      this.keys.running,
      "RIGHT",
      "LEFT",
      0,
    );
    if (!id) return null;

    const [data, attempts] = await Promise.all([
      this.client.hget(this.keys.jobs, id),
      this.client.hget(this.keys.attempts, id),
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
    // null = the job succeeded
    let error: string | null = null;
    if (!data) {
      error = `myq: job data missing for id ${id}`;
      console.log("error:", error);
    } else {
      try {
        const job = new Job(id, JSON.parse(data));
        job.attempts = Number(attempts);
        await cb(job);
      } catch (e) {
        error = e instanceof Error ? (e.stack ?? e.message) : String(e);
        console.log("error: job failed", id, e);
      }
    }

    return (await this._runScript(
      "completeJob",
      this.hotKeys,
      [
        id,
        error === null ? "1" : "0",
        this.args.retryCount,
        this.args.backoff,
        this.cb ? "1" : "0", // don't take another job if we are shutting down
        this.args.removeCompletedJobs,
        this.args.removeFailedJobs,
        error ?? "",
      ],
    )) as RawJob | null;
  }

  // put a job we took but never started back at the front of waiting
  private async _requeue(id: string) {
    await this._runScript(
      "requeueJob",
      [
        this.keys.running,
        this.keys.waiting,
        this.keys.stalling,
      ],
      [id],
    );
  }

  // tell the stalled check that our active jobs are still alive
  private async _heartbeat() {
    if (!this.active.size) return;
    await this.client.srem(this.keys.stalling, ...this.active);
  }

  // recover jobs whose worker died; only one worker runs it per interval
  private async _checkStalled() {
    const recovered = (await this._runScript(
      "checkStalled",
      [
        this.keys.running,
        this.keys.waiting,
        this.keys.failed,
        this.keys.stalling,
        this.keys.attempts,
        this.keys.stallCheck,
        this.keys.delayed,
        this.keys.jobs,
        this.keys.errors,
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
        [this.keys.delayed, this.keys.waiting],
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

  // wake up bclient's blmove, found by its name since its id changes on reconnect
  private async _unblockWorkers() {
    const list = (await this.client.client("LIST")) as string;
    for (const line of list.split("\n")) {
      if (line.match(/(?:^| )name=(\S*)/)?.[1] !== this.bclientName) continue;
      const id = line.match(/^id=(\d+)/)?.[1];
      if (id) await this.client.client("UNBLOCK", id);
    }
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
      try {
        await this._unblockWorkers();
      } catch (e) {
        // CLIENT is disabled on this server, or redis is down: drop the
        // blocking connection instead, which fails the pending blmoves
        console.log("error: unblock workers, closing the connection", e);
        this.bclient.disconnect();
      }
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
