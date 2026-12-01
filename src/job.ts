export class Job {
  public id: string;
  public data: any;
  public attempts = 0;

  constructor(id: string, data: any) {
    this.id = id;
    this.data = data;
  }
}
