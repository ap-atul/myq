export class Job {
  public id: string;
  public data: any;
  public attempts = 0;

  constructor(data: any) {
    this.id = crypto.randomUUID();
    this.data = data;
  }
}
