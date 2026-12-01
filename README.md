## myq

as it says it's my q. building a simple job-queue with node + redis. (very opinionated)

this project is meant to learn how job-queues like bullmq, bee-queue works under the hood. though bullmq is quite complex to understand as it uses lot of lua script with redis client, this will be very simpler view of that.

> > warning: not to be used for production; lol

### run it

1. queue two jobs with `npm run dev`
2. start worker `npm run worker`
3. goto 1.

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
2. handles retries (todo: with exponential backoff)
3. handles stalled job re-queue
4. todo: delayed job
