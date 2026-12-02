import type { Job } from "./src/job";
import { Queue } from "./src/queue";

const run = async () => {
  const queue = new Queue("mail", {
    removeCompletedJobs: 10, // keep the last 10 completed job ids
    removeFailedJobs: 10, // keep the last 10 failed jobs, with their data
    redis: { host: "localhost", port: 6379 }, // any ioredis options
  });
  // the job succeeds when this returns, and fails (and is retried) when it
  // throws; a failed job's error can be read with queue.getJobError(id)
  await queue.process((job: Job) => {
    console.log("job completed correctly ", job);
  });
};

run().catch(console.error);
