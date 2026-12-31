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
  private waiters: Array<() => void> = []
  private reserved = 0
  private timer: ReturnType<typeof setTimeout> | undefined
  private flushing: Promise<void> | undefined

  constructor(
    private readonly handler: (items: T[]) => Promise<R[]>,
    private readonly options: MicroBatchOptions,
  ) {}

  get size() { return this.pending.length }

  async enqueue(item: T): Promise<R> {
    // Reserved slots stop thundering-herd waiters exceeding capacity.
    while (this.pending.length + this.reserved >= this.options.maxQueue) {
      // react-doctor-disable-next-line react-doctor/async-await-in-loop -- A wakeup is not a reservation; recheck capacity before admitting the item.
      await new Promise<void>((resolve) => this.waiters.push(resolve))
    }
    this.reserved++
    let released = false
    const release = () => { if (!released) { released = true; this.reserved--; this.releaseWaiters() } }
    try {
      const result = this.enqueueReserved(item)
      // Item is in pending now; holding the reservation too would
      // double-count it against capacity. Release exactly once: a later
      // commit failure must not release again (reserved went negative,
      // over-admitting past maxQueue — Astra P2).
      release()
      return await result
    } catch (error) { release(); throw error }
  }

  private enqueueReserved(item: T): Promise<R> {
    return new Promise<R>((resolve, reject) => {
      this.pending.push({ item, resolve, reject })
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
  async flush(): Promise<void> {
    if (this.timer !== undefined) { clearTimeout(this.timer); this.timer = undefined }
    if (this.flushing) return this.flushing
    this.flushing = (async () => {
      while (this.pending.length) {
        const batch = this.pending.splice(0, this.options.maxBatch)
        this.releaseWaiters()
        try {
          // react-doctor-disable-next-line react-doctor/async-await-in-loop -- Settle each batch before starting the next to preserve commit order.
          const results = await this.handler(batch.map((entry) => entry.item))
          if (results.length !== batch.length) throw new Error("Micro-batch handler returned wrong result count.")
          batch.forEach((entry, index) => entry.resolve(results[index]!))
        } catch (error) {
          batch.forEach((entry) => entry.reject(error))
        }
      }
    })().finally(() => { this.flushing = undefined })
    return this.flushing
  }

  private releaseWaiters() {
    const slots = Math.max(0, this.options.maxQueue - this.pending.length - this.reserved)
    for (const wake of this.waiters.splice(0, slots)) wake()
  }
}
