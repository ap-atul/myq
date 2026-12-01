import type { Job } from "./job";
import { Queue } from "./queue";

const run = async () => {
  const queue = new Queue("mail");
  await queue.process((job: Job) => {
    console.log("job completed correctly ", job);
    return true;
  });
};

run().catch(console.error);
