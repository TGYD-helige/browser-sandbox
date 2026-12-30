type JobArgs = [{ parsed?: URL }, import("node:net").Socket, ...unknown[]];
interface Job {
  args: JobArgs;
}
type Queue = Array<Job> & {
  limit(...options: unknown[]): (...args: JobArgs) => Promise<unknown>;
};
export function createBrowserLimiter(
  Limiter: new (...args: any[]) => Queue,
  ...args: unknown[]
) {
  const requests = new WeakMap();
  const tracked = (req: JobArgs[0]) => req?.parsed?.searchParams.has("trackingId");
  return new (class extends Limiter {
    constructor(...options: any[]) {
      super(...options);
    }
    push(job: Job) {
      const [req, socket] = job.args;
      if (tracked(req)) {
        // Admission may yield to health checks after the client has disconnected.
        if (socket.destroyed || socket.readableEnded) return this.length;
        const request = requests.get(socket);
        if (request) request.job = job;
      }
      return super.push(job);
    }
    limit(...options: unknown[]) {
      const limited = super.limit(...options);
      return (...args: JobArgs) => {
        const [req, socket] = args;
        if (!tracked(req)) return limited(...args);
        const aborted = Promise.withResolvers();
        const request: { job?: any } = {};
        requests.set(socket, request);
        const cancel = () => {
          const index = this.indexOf(request.job);
          if (request.job && index < 0) return; // Browserless still owns running requests.
          if (index >= 0) this.splice(index, 1);
          socket.destroy();
          aborted.reject(Error("browser_launch_cancelled"));
        };
        socket.once("close", cancel);
        socket.once("end", cancel);
        const pending = limited(...args);
        if (socket.destroyed || socket.readableEnded) cancel();
        return Promise.race([pending, aborted.promise]).finally(() => {
          socket.off("close", cancel);
          socket.off("end", cancel);
          requests.delete(socket);
        });
      };
    }
  })(...args);
}
