import { Queue } from "./src/queue";

const run = async () => {
  const queue = new Queue("mail", {
    removeCompletedJobs: 10, // keep the last 10 completed job ids
    removeFailedJobs: 10, // keep the last 10 failed jobs, with their data
    redis: { host: "localhost", port: 6379 }, // any ioredis options
  });
  try {
    await queue.push({ to: "user@example.com" });
    await queue.push({ to: "two@example.com" });
    // console.log("add job with id", job.id);
    // console.log("getting job with id", await queue.getJobById(job.id));
    // console.log("deleting job with id ", await queue.deleteJobData(job.id));
  } finally {
    // always close, or the open connections keep the process running
    await queue.disconnect();
  }
};

run().catch(console.error);
