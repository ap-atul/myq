export class Job {
  public id: string;
  public data: any;
  constructor(data: any) {
    this.id = crypto.randomUUID();
    this.data = data;
  }
}
