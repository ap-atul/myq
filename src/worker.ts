import type { Job } from "./job";
import { Queue } from "./queue";

const run = async () => {
  const queue = new Queue("mail");
  await queue.process((job: Job) => {
    if (job.attempts === 2) {
      console.log("job completed correctly");
      return true;
    }
    throw new Error("job failed");
  });
};

run().catch(console.error);
