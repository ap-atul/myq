import type { Job } from "./job";
import { Queue } from "./queue";

const run = async () => {
  const queue = new Queue("mail");
  await queue.process((job: Job) => {
    console.log("new job came in ", job.id, job.data);
    return true;
  });
};

run().catch(console.error);
