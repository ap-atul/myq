import assert from "node:assert/strict";
import { after, afterEach, describe, test } from "node:test";
import Redis from "ioredis";
import type { Job } from "../src/job";
import type { Queue } from "../src/queue";
import {
  cleanup,
  key,
  makeQueue,
  redis,
  uniqueName,
  waitFor,
} from "./helpers";

// queues opened by a test, closed + cleaned after it
let open: { queue: Queue; name: string }[] = [];

const newQueue = (options: Parameters<typeof makeQueue>[1] = {}) => {
  const name = uniqueName();
  const queue = makeQueue(name, options);
  open.push({ queue, name });
  return { queue, name };
};

afterEach(async () => {
  for (const { queue, name } of open) {
    await queue.disconnect();
    await cleanup(name);
  }
  open = [];
});

after(async () => {
  await redis.quit();
});

describe("push", () => {
  test("stores job data and adds it to waiting", async () => {
    const { queue, name } = newQueue();
    const job = await queue.push({ to: "a@example.com" });

    assert.equal(job.id, "1");
    assert.deepEqual(job.data, { to: "a@example.com" });
    assert.equal(await queue.getJobById(job.id), '{"to":"a@example.com"}');
    assert.deepEqual(await redis.lrange(key(name, "waiting"), 0, -1), ["1"]);
  });

  test("gives every job a new id", async () => {
    const { queue } = newQueue();
    const a = await queue.push({ n: 1 });
    const b = await queue.push({ n: 2 });
    assert.notEqual(a.id, b.id);
  });

  test("delayed job goes into the delayed set, not waiting", async () => {
    const { queue, name } = newQueue();
    const job = await queue.push({}, { delay: 60_000 });

    assert.equal(await redis.llen(key(name, "waiting")), 0);
    const score = await redis.zscore(key(name, "delayed"), job.id);
    assert.ok(score, "job should be in delayed");
    assert.ok(Number(score) > Date.now() + 50_000);
  });

  test("rejects a negative or non-number delay", async () => {
    const { queue } = newQueue();
    await assert.rejects(queue.push({}, { delay: -1 }), /delay/);
    await assert.rejects(queue.push({}, { delay: NaN }), /delay/);
  });
});

describe("process", () => {
  test("runs a job and moves it to success", async () => {
    const { queue, name } = newQueue();
    const seen: Job[] = [];
    await queue.push({ to: "a@example.com" });
    await queue.process((job) => {
      seen.push(job);
      return true;
    });

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 1,
      3000,
      "job in success",
    );
    assert.equal(seen.length, 1);
    assert.deepEqual(seen[0]?.data, { to: "a@example.com" });
    assert.equal(seen[0]?.attempts, 0);
    assert.equal(await redis.llen(key(name, "running")), 0);
    // data is deleted once the job succeeds
    assert.equal(await queue.getJobById(seen[0]!.id), null);
  });

  test("picks up jobs pushed after the worker started", async () => {
    const { queue, name } = newQueue();
    await queue.process(() => true);
    await queue.push({ n: 1 });
    await queue.push({ n: 2 });

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 2,
      3000,
      "2 jobs in success",
    );
  });

  test("runs jobs in the order they were pushed", async () => {
    const { queue, name } = newQueue();
    for (let n = 0; n < 5; n++) await queue.push({ n });
    const order: number[] = [];
    await queue.process((job) => {
      order.push(job.data.n);
      return true;
    });

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 5,
      3000,
      "5 jobs in success",
    );
    assert.deepEqual(order, [0, 1, 2, 3, 4]);
  });

  test("retries a failing job, then moves it to failed", async () => {
    const { queue, name } = newQueue({ retryCount: 2 });
    const attempts: number[] = [];
    const job = await queue.push({});
    await queue.process((j) => {
      attempts.push(j.attempts);
      throw new Error("nope");
    });

    await waitFor(
      async () => (await redis.llen(key(name, "failed"))) === 1,
      3000,
      "job in failed",
    );
    // first run + 2 retries
    assert.deepEqual(attempts, [0, 1, 2]);
    assert.deepEqual(await redis.lrange(key(name, "failed"), 0, -1), [job.id]);
    assert.equal(await redis.llen(key(name, "success")), 0);
  });

  test("a thrown error counts as a failed attempt", async () => {
    const { queue, name } = newQueue({ retryCount: 1 });
    let runs = 0;
    await queue.push({});
    await queue.process(() => {
      runs++;
      if (runs === 1) throw new Error("boom");
      return true;
    });

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 1,
      3000,
      "job in success after retry",
    );
    assert.equal(runs, 2);
    // errors are only saved for jobs that end up in failed
    assert.equal(await redis.hlen(key(name, "errors")), 0);
  });

  test("waits the backoff before retrying", async () => {
    const { queue, name } = newQueue({ retryCount: 1, backoff: 300 });
    const times: number[] = [];
    await queue.push({});
    await queue.process(() => {
      times.push(Date.now());
      if (times.length === 1) throw new Error("first try fails");
    });

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 1,
      3000,
      "job in success after retry",
    );
    assert.equal(times.length, 2);
    assert.ok(
      times[1]! - times[0]! >= 250,
      `retry came after ${times[1]! - times[0]!}ms`,
    );
  });

  test("runs a delayed job only after its delay", async () => {
    const { queue, name } = newQueue();
    const pushedAt = Date.now();
    let ranAt = 0;
    await queue.push({}, { delay: 300 });
    await queue.process(() => {
      ranAt = Date.now();
      return true;
    });

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 1,
      3000,
      "delayed job in success",
    );
    assert.ok(ranAt - pushedAt >= 250, `ran after ${ranAt - pushedAt}ms`);
  });

  test("runs jobs at the same time with concurrency", async () => {
    const { queue, name } = newQueue();
    for (let n = 0; n < 4; n++) await queue.push({ n });
    let running = 0;
    let peak = 0;
    await queue.process(async () => {
      running++;
      peak = Math.max(peak, running);
      await new Promise((r) => setTimeout(r, 100));
      running--;
      return true;
    }, 4);

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 4,
      3000,
      "4 jobs in success",
    );
    assert.ok(peak > 1, `peak concurrency was ${peak}`);
  });

  test("rejects a bad concurrency", async () => {
    const { queue } = newQueue();
    await assert.rejects(queue.process(() => true, 0), /concurrency/);
    await assert.rejects(queue.process(() => true, 1.5), /concurrency/);
  });

  test("rejects calling process twice", async () => {
    const { queue } = newQueue();
    await queue.process(() => true);
    await assert.rejects(queue.process(() => true), /already called/);
  });
});

describe("stalled jobs", () => {
  test("recovers a job left in running by a dead worker", async () => {
    const { queue, name } = newQueue({ stallInterval: 200 });
    const job = await queue.push({ n: 1 });
    // simulate a worker that took the job and crashed
    await redis.lmove(
      key(name, "waiting"),
      key(name, "running"),
      "RIGHT",
      "LEFT",
    );

    const seen: Job[] = [];
    await queue.process((j) => {
      seen.push(j);
      return true;
    });

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 1,
      3000,
      "stalled job in success",
    );
    assert.equal(seen.length, 1);
    assert.equal(seen[0]?.id, job.id);
    // recovery counts as a failed attempt
    assert.equal(seen[0]?.attempts, 1);
  });

  test("does not take back a slow job that is still heartbeating", async () => {
    const { queue, name } = newQueue({ stallInterval: 100 });
    let runs = 0;
    await queue.push({});
    await queue.process(async () => {
      runs++;
      await new Promise((r) => setTimeout(r, 500)); // several stall intervals
      return true;
    });

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 1,
      3000,
      "slow job in success",
    );
    assert.equal(runs, 1);
    assert.equal(await redis.llen(key(name, "failed")), 0);
  });
});

describe("disconnect", () => {
  const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

  test("waits for a running job to finish", async () => {
    const { queue, name } = newQueue();
    let started = false;
    let finished = false;
    await queue.push({});
    await queue.process(async () => {
      started = true;
      await sleep(300);
      finished = true;
      return true;
    });

    await waitFor(() => started, 3000, "job to start");
    await queue.disconnect();
    assert.ok(finished, "disconnect returned before the job finished");
    // the result was recorded before the connection closed
    assert.equal(await redis.llen(key(name, "success")), 1);
    assert.equal(await redis.llen(key(name, "running")), 0);
  });

  test("waits for every job when running with concurrency", async () => {
    const { queue, name } = newQueue();
    for (let n = 0; n < 3; n++) await queue.push({ n });
    let started = 0;
    await queue.process(async () => {
      started++;
      await sleep(200);
      return true;
    }, 3);

    await waitFor(() => started === 3, 3000, "3 jobs to start");
    await queue.disconnect();
    assert.equal(await redis.llen(key(name, "success")), 3);
    assert.equal(await redis.llen(key(name, "running")), 0);
  });

  test("leaves jobs that have not started in waiting", async () => {
    const { queue, name } = newQueue();
    for (let n = 0; n < 3; n++) await queue.push({ n });
    const ran: number[] = [];
    await queue.process(async (job) => {
      ran.push(job.data.n);
      await sleep(200);
      return true;
    });

    await waitFor(() => ran.length === 1, 3000, "first job to start");
    await queue.disconnect();
    assert.deepEqual(ran, [0]);
    assert.equal(await redis.llen(key(name, "success")), 1);
    assert.equal(await redis.llen(key(name, "running")), 0);
    // still in push order, and not counted as attempts
    assert.deepEqual(await redis.lrange(key(name, "waiting"), 0, -1), [
      "3",
      "2",
    ]);
    assert.equal(await redis.hlen(key(name, "attempts")), 0);
  });

  test("returns quickly when the workers are idle", async () => {
    const { queue } = newQueue();
    await queue.process(() => true, 4);
    await sleep(50); // let every loop block on blmove

    const start = Date.now();
    await queue.disconnect();
    assert.ok(Date.now() - start < 500, `took ${Date.now() - start}ms`);
  });

  test("does not lose jobs pushed while it is closing", async () => {
    const { queue, name } = newQueue();
    let ran = 0;
    await queue.process(() => {
      ran++;
      return true;
    }, 2);
    await sleep(50);

    const other = makeQueue(name);
    const pushes = Promise.all(
      Array.from({ length: 50 }, (_, n) => other.push({ n })),
    );
    await queue.disconnect();
    await pushes;
    await other.disconnect();

    // every job either ran or is still waiting, none stuck in running
    const waiting = await redis.llen(key(name, "waiting"));
    assert.equal(ran + waiting, 50);
    // success only keeps the last 10
    assert.equal(await redis.llen(key(name, "success")), Math.min(ran, 10));
    assert.equal(await redis.llen(key(name, "running")), 0);
  });

  test("can be called more than once", async () => {
    const { queue } = newQueue();
    await queue.process(() => true);
    await Promise.all([queue.disconnect(), queue.disconnect()]);
    await queue.disconnect();
  });
});

describe("removeCompletedJobs / removeFailedJobs", () => {
  const range = (n: number) => Array.from({ length: n }, (_, i) => i);

  test("keeps only the newest completed jobs", async () => {
    const { queue, name } = newQueue({ removeCompletedJobs: 3 });
    for (const n of range(5)) await queue.push({ n });
    await queue.process(() => true);

    await waitFor(
      async () => (await redis.llen(key(name, "waiting"))) === 0,
      3000,
      "waiting to drain",
    );
    await queue.disconnect();
    assert.deepEqual(await redis.lrange(key(name, "success"), 0, -1), [
      "5",
      "4",
      "3",
    ]);
    assert.equal(await redis.hlen(key(name, "jobs")), 0);
  });

  test("0 keeps no completed jobs", async () => {
    const { queue, name } = newQueue({ removeCompletedJobs: 0 });
    let ran = 0;
    for (const n of range(3)) await queue.push({ n });
    await queue.process(() => {
      ran++;
      return true;
    });

    await waitFor(() => ran === 3, 3000, "3 jobs to run");
    await queue.disconnect();
    assert.equal(await redis.exists(key(name, "success")), 0);
  });

  test("keeps only the newest failed jobs, with their data", async () => {
    const { queue, name } = newQueue({ retryCount: 1, removeFailedJobs: 2 });
    for (const n of range(4)) await queue.push({ n });
    await queue.process(() => {
      throw new Error("nope");
    });

    await waitFor(
      async () =>
        (await redis.llen(key(name, "waiting"))) === 0 &&
        (await redis.llen(key(name, "running"))) === 0,
      3000,
      "jobs to fail",
    );
    await queue.disconnect();
    assert.deepEqual(await redis.lrange(key(name, "failed"), 0, -1), [
      "4",
      "3",
    ]);
    // the jobs trimmed off lose their data and attempt count
    assert.deepEqual(
      (await redis.hkeys(key(name, "jobs"))).sort(),
      ["3", "4"],
    );
    assert.deepEqual(
      (await redis.hkeys(key(name, "attempts"))).sort(),
      ["3", "4"],
    );
    assert.deepEqual((await redis.hkeys(key(name, "errors"))).sort(), [
      "3",
      "4",
    ]);
    assert.equal(await redis.hget(key(name, "jobs"), "1"), null);
  });

  test("0 keeps no failed jobs or their data", async () => {
    const { queue, name } = newQueue({ retryCount: 0, removeFailedJobs: 0 });
    let ran = 0;
    for (const n of range(3)) await queue.push({ n });
    await queue.process(() => {
      ran++;
      throw new Error("nope");
    });

    await waitFor(() => ran === 3, 3000, "3 jobs to run");
    await queue.disconnect();
    assert.equal(await redis.exists(key(name, "failed")), 0);
    assert.equal(await redis.hlen(key(name, "jobs")), 0);
    assert.equal(await redis.hlen(key(name, "attempts")), 0);
    assert.equal(await redis.hlen(key(name, "errors")), 0);
  });

  test("trims failed jobs from the stalled check too", async () => {
    const { queue, name } = newQueue({
      stallInterval: 200,
      retryCount: 0,
      removeFailedJobs: 1,
    });
    for (const n of range(3)) await queue.push({ n });
    // simulate a worker that took all 3 jobs and crashed
    for (const _ of range(3))
      await redis.lmove(
        key(name, "waiting"),
        key(name, "running"),
        "RIGHT",
        "LEFT",
      );

    await queue.process(() => true);
    await waitFor(
      async () => (await redis.llen(key(name, "running"))) === 0,
      3000,
      "stalled jobs to fail",
    );
    await queue.disconnect();
    assert.equal(await redis.llen(key(name, "failed")), 1);
    assert.equal(await redis.hlen(key(name, "jobs")), 1);
    assert.equal(await redis.hlen(key(name, "attempts")), 1);
    const [id] = await redis.lrange(key(name, "failed"), 0, -1);
    assert.match(
      (await redis.hget(key(name, "errors"), id!)) ?? "",
      /stalled/,
    );
  });

  test("rejects a negative or non-integer count", () => {
    for (const bad of [-1, 1.5, NaN]) {
      assert.throws(
        () => makeQueue(uniqueName(), { removeCompletedJobs: bad }),
        /removeCompletedJobs/,
      );
      assert.throws(
        () => makeQueue(uniqueName(), { removeFailedJobs: bad }),
        /removeFailedJobs/,
      );
    }
  });
});

describe("options", () => {
  test("rejects delayedInterval of 0 without leaving connections open", () => {
    assert.throws(
      () => makeQueue(uniqueName(), { delayedInterval: 0 }),
      /delayedInterval/,
    );
  });
});

describe("job result", () => {
  const drained = (name: string) => async () =>
    (await redis.llen(key(name, "waiting"))) === 0 &&
    (await redis.llen(key(name, "running"))) === 0 &&
    (await redis.zcard(key(name, "delayed"))) === 0;

  test("returning nothing counts as success", async () => {
    const { queue, name } = newQueue();
    await queue.push({});
    await queue.process(async () => {
      await new Promise((r) => setTimeout(r, 10));
    });

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 1,
      3000,
      "job in success",
    );
  });

  test("returning false still counts as success, only throwing fails", async () => {
    const { queue, name } = newQueue();
    await queue.push({});
    await queue.process(() => false);

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 1,
      3000,
      "job in success",
    );
    assert.equal(await redis.llen(key(name, "failed")), 0);
  });

  test("saves the error of a job that ends up in failed", async () => {
    const { queue, name } = newQueue({ retryCount: 1 });
    const job = await queue.push({});
    await queue.process(() => {
      throw new Error("smtp is down");
    });

    await waitFor(drained(name), 3000, "job to fail");
    const error = await queue.getJobError(job.id);
    assert.match(error ?? "", /^Error: smtp is down\n\s+at /);
  });

  test("saves non-Error throws as text", async () => {
    const { queue, name } = newQueue({ retryCount: 0 });
    const job = await queue.push({});
    await queue.process(() => {
      throw "plain string";
    });

    await waitFor(drained(name), 3000, "job to fail");
    assert.equal(await queue.getJobError(job.id), "plain string");
  });

  test("a job with broken data fails instead of getting stuck", async () => {
    const { queue, name } = newQueue({ retryCount: 0 });
    const job = await queue.push({});
    await redis.hset(key(name, "jobs"), job.id, "{not json");
    let ran = false;
    await queue.process(() => {
      ran = true;
    });

    await waitFor(drained(name), 3000, "job to fail");
    assert.equal(ran, false);
    assert.deepEqual(await redis.lrange(key(name, "failed"), 0, -1), [job.id]);
    assert.match((await queue.getJobError(job.id)) ?? "", /SyntaxError/);
  });

  test("a successful job has no error", async () => {
    const { queue, name } = newQueue();
    const job = await queue.push({});
    await queue.process(() => {});

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 1,
      3000,
      "job in success",
    );
    assert.equal(await queue.getJobError(job.id), null);
  });
});

describe("redis options", () => {
  test("connects with the given options", async () => {
    const name = uniqueName();
    const db1 = new Redis({ db: 1 });
    const queue = makeQueue(name, { redis: { db: 1 } });
    try {
      await queue.push({ n: 1 });
      assert.equal(await db1.llen(key(name, "waiting")), 1);
      assert.equal(await redis.exists(key(name, "waiting")), 0);

      await queue.process(() => {});
      await waitFor(
        async () => (await db1.llen(key(name, "success"))) === 1,
        3000,
        "job in success on db 1",
      );
    } finally {
      await queue.disconnect();
      const keys = await db1.keys(`myq:${name}:*`);
      if (keys.length) await db1.del(...keys);
      await db1.quit();
    }
  });
});

describe("reconnect", () => {
  // closes every connection whose name starts with prefix, like a network blip
  const dropConnections = async (prefix: string) => {
    const list = (await redis.client("LIST")) as string;
    let dropped = 0;
    for (const line of list.split("\n")) {
      const name = line.match(/(?:^| )name=(\S*)/)?.[1];
      const id = line.match(/^id=(\d+)/)?.[1];
      if (id && name?.startsWith(prefix)) {
        await redis.client("KILL", "ID", id);
        dropped++;
      }
    }
    return dropped;
  };

  // a worker blocked on blmove again, on its new connection
  const workerIsWaiting = (prefix: string) => async () => {
    const list = (await redis.client("LIST")) as string;
    return list
      .split("\n")
      .some(
        (line) =>
          line.includes(` name=${prefix}:blocking:`) &&
          line.includes(" cmd=blmove"),
      );
  };

  const newNamedQueue = () => {
    const connectionName = uniqueName();
    const q = newQueue({ redis: { connectionName } });
    return { ...q, connectionName };
  };

  test("keeps running jobs after its connections drop", async () => {
    const { queue, name, connectionName } = newNamedQueue();
    await queue.process(() => {});
    await waitFor(workerIsWaiting(connectionName), 3000, "worker to wait");

    assert.equal(await dropConnections(connectionName), 2);
    await queue.push({ n: 1 });
    await queue.push({ n: 2 });

    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 2,
      5000,
      "jobs in success after reconnect",
    );
  });

  test("records a job that was running while the connections dropped", async () => {
    const { queue, name, connectionName } = newNamedQueue();
    let started = false;
    await queue.push({});
    await queue.process(async () => {
      started = true;
      await new Promise((r) => setTimeout(r, 200));
    });

    await waitFor(() => started, 3000, "job to start");
    await dropConnections(connectionName);
    await waitFor(
      async () => (await redis.llen(key(name, "success"))) === 1,
      5000,
      "job in success after reconnect",
    );
    assert.equal(await redis.llen(key(name, "running")), 0);
  });

  test("disconnect still returns quickly after a reconnect", async () => {
    const { queue, connectionName } = newNamedQueue();
    await queue.process(() => {}, 3);
    await waitFor(workerIsWaiting(connectionName), 3000, "worker to wait");

    await dropConnections(connectionName);
    await waitFor(workerIsWaiting(connectionName), 5000, "worker to wait again");

    const start = Date.now();
    await queue.disconnect();
    assert.ok(Date.now() - start < 1000, `took ${Date.now() - start}ms`);
  });
});
