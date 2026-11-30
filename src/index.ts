import { Queue } from "./queue";

console.log("hello world");

const run = async () => {
  const queue = new Queue("mail");
  await queue.createJob("welcome", { to: "user@example.com" });
  await queue.process(async (job) => {
    console.log("processing ", job);
  });
};

run().catch(console.error);
