import type { Job } from "./src/job";
import { Queue } from "./src/queue";

const run = async () => {
  const queue = new Queue("mail", {
    removeCompletedJobs: 10, // keep the last 10 completed job ids
    removeFailedJobs: 10, // keep the last 10 failed jobs, with their data
  });
  await queue.process((job: Job) => {
    console.log("job completed correctly ", job);
    return true;
  });
};

run().catch(console.error);
