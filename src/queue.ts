// the main queue class holding jobs, and overall options
export class Queue {
  private PREFIX = "myq";
  private _name = "myq";

  constructor(name: string) {
    // todo: connect redis
    console.log("hi");
    this._name = name;
  }

  public async createJob(name: string, data: any) {
    // todo: put into redis
    console.log("adding new job", name, data);
  }

  public async process(fn: Function) {
    // todo: list to redis
    const job = {}; //read job
    await fn(job);
  }
}
