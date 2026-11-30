import { Queue } from "./queue";

const run = async () => {
  const queue = new Queue("mail");
  const job = await queue.push({ to: "user@example.com" });
  console.log("add job with id", job.id);
  console.log("getting job with id", await queue.getJobById(job.id));
  console.log("deleting job with id ", await queue.deleteJobData(job.id));

  queue.disconnect();
};

run().catch(console.error);
