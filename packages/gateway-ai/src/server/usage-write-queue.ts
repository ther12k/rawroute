/**
 * Bounded micro-batch group-commit queue for usage/billing writes.
 * Callers await the returned promise, which resolves only after the batch
 * handler (one SQLite transaction) commits — durability is identical to a
 * per-request transaction, only the fsync is amortized across the batch.
 * Backpressure: enqueue waits while the queue is at capacity instead of
 * growing memory unboundedly; a full batch flushes immediately.
 */
export interface MicroBatchOptions {
  maxBatch: number
  maxQueue: number
  flushDelayMs: number
}

interface Pending<T, R> {
  item: T
  resolve: (value: R) => void
  reject: (error: unknown) => void
}

export class MicroBatchQueue<T, R> {
  private pending: Pending<T, R>[] = []
  private waiters: Pending<T, R>[] = []
  private timer: ReturnType<typeof setTimeout> | undefined
  private flushing: Promise<void> | undefined

  constructor(
    private readonly handler: (items: T[]) => Promise<R[]>,
    private readonly options: MicroBatchOptions,
  ) {}

  get size() { return this.pending.length }

  enqueue(item: T): Promise<R> {
    return new Promise<R>((resolve, reject) => {
      const entry = { item, resolve, reject }
      if (this.pending.length >= this.options.maxQueue) {
        this.waiters.push(entry)
        return
      }
      this.pending.push(entry)
      if (this.flushing) return // The active drain will take this entry.
      if (this.pending.length >= this.options.maxBatch) void this.flush()
      else this.schedule()
    })
  }

  private schedule() {
    if (this.timer !== undefined || this.options.flushDelayMs <= 0) {
      if (this.options.flushDelayMs <= 0) void this.flush()
      return
    }
    this.timer = setTimeout(() => { this.timer = undefined; void this.flush() }, this.options.flushDelayMs)
    ;(this.timer as { unref?: () => void }).unref?.()
  }

  /** Flush all currently queued items; safe to call concurrently. */
  flush(): Promise<void> {
    if (this.timer !== undefined) { clearTimeout(this.timer); this.timer = undefined }
    if (this.flushing) return this.flushing
    if (!this.pending.length) return Promise.resolve()

    const drain = Promise.withResolvers<void>()
    this.flushing = drain.promise
    const next = () => {
      if (!this.pending.length) {
        this.flushing = undefined
        drain.resolve()
        return
      }
      const batch = this.pending.splice(0, this.options.maxBatch)
      // Transfer each freed slot directly to the oldest waiter before the
      // handler runs. No wakeups, double-counting or later release on failure.
      for (const entry of this.waiters.splice(0, batch.length)) this.pending.push(entry)
      void this.commit(batch).then(next)
    }
    next()
    return drain.promise
  }

  private async commit(batch: Pending<T, R>[]) {
    try {
      const results = await this.handler(batch.map((entry) => entry.item))
      if (results.length !== batch.length) throw new Error("Micro-batch handler returned wrong result count.")
      batch.forEach((entry, index) => entry.resolve(results[index]!))
    } catch (error) {
      batch.forEach((entry) => entry.reject(error))
    }
  }
}
