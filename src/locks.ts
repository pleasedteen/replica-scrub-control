/**
 * A minimal async mutex. Every mutation of a single key (a foreground
 * overwrite, a patrol repair) is serialized through one of these, so a repair
 * can never interleave with a client write for the same object.
 */
export class Mutex {
  private tail: Promise<void> = Promise.resolve();

  async runExclusive<T>(fn: () => Promise<T>): Promise<T> {
    const previous = this.tail;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    this.tail = previous.then(() => gate);
    await previous;
    try {
      return await fn();
    } finally {
      release();
    }
  }
}
