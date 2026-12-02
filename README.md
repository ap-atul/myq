## myq

as it says it's my q. building a simple job-queue with node + redis. (very opinionated)

this project is meant to learn how job-queues like bullmq, bee-queue works under the hood. though bullmq is quite complex to understand as it uses lot of lua script with redis client, this will be very simpler view of that.

> warning: not to be used for production; lol

inspiration [bee-queue](https://github.com/bee-queue/bee-queue)

### run it

1. queue two jobs with `npm run dev`
2. start worker `npm run worker`
3. goto 1.

### tests

needs redis running on localhost:6379. each test uses its own queue name and deletes its keys afterwards.

```sh
npm test
```

### working

the queue class is responsible for putting jobs in queues and waiting on new jobs. a worker is just a callback which can be added with `process` function.

the way it works

- when a new job comes in, the job data is stored in redis with `set` along with pushing its job.id to `waiting` list with `lpush`
- to read a job from the waiting queue, i use `blmove` which pushes from `waiting` to `running` list, and also returns the key i.e. job.id
- this job.id is our running job, which we can then `get` data from redis and run the supplied callback function of the worker
- once job is ran, we do `blmove` to either `sucess` or `failed` list.
- currently job.daa is deleted if cb returns true.

this is how easy it is to build a job queue. though there are other improvements needed to make it somewhat a job-queue. we will need to managed, stalled jobs, failed retries, and connection lost handling.

### features

1. add new job, add new worker
2. handles retries with exponential backoff (`backoff` option, base ms; doubles each attempt)
3. handles stalled job re-queue
4. delayed jobs: `queue.push(data, { delay: 5000 })`. delayed jobs and retries wait in a `delayed` sorted set (score = time they may run, from redis' clock) and a timer moves due ones into `waiting` every `delayedInterval` ms
5. graceful shutdown: `queue.disconnect()` stops taking new jobs and waits for running ones to finish; jobs taken but not started go back to `waiting`
6. keeps finished jobs bounded: `removeCompletedJobs` (default 1000) and `removeFailedJobs` (default 5000) are how many of the newest jobs to keep in the `success` / `failed` lists; older ones are trimmed off, and trimmed failed jobs lose their data + attempt count too. `0` keeps none: `new Queue("mail", { removeCompletedJobs: 10, removeFailedJobs: 10 })`
7. redis options: `new Queue("mail", { redis: { host, port, password, db, tls } })` takes any ioredis options, used for both of the queue's connections. defaults to localhost:6379
8. reconnects: after a dropped connection or a redis restart the queue reconnects and keeps working. waiting workers pick up jobs again, a job that was running at the time still gets its result saved, and `disconnect()` still works. the lua scripts are read from disk and cached in redis on first use, so redis being down at startup or losing its script cache is fine too
9. job success / failure: a job succeeds when the `process` callback returns (whatever it returns, so `async` callbacks with no return just work) and fails when it throws or its promise rejects. a job whose data can't be read fails too, instead of getting stuck in `running`
10. errors on failed jobs: when a job ends up in `failed` (retries used up, or stalled too often), its error (message + stack) is saved and can be read with `queue.getJobError(id)`. errors are not saved while a job is still retrying or once it succeeds, and are removed along with the job when the `failed` list is trimmed
