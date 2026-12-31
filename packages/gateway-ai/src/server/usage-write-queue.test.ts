import { expect, test } from "bun:test"
import { MicroBatchQueue } from "./usage-write-queue"

test("coalesces concurrent writes into one batch, resolves after handler", async () => {
  const batches: number[][] = []
  const queue = new MicroBatchQueue<number, number>(async (items) => {
    batches.push(items)
    return items.map((item) => item * 2)
  }, { maxBatch: 64, maxQueue: 1024, flushDelayMs: 5 })
  const results = await Promise.all([1, 2, 3, 4].map((item) => queue.enqueue(item)))
  expect(results).toEqual([2, 4, 6, 8])
  expect(batches).toEqual([[1, 2, 3, 4]])
})

test("full batch flushes immediately without waiting for delay", async () => {
  const batches: number[][] = []
  const queue = new MicroBatchQueue<number, number>(async (items) => {
    batches.push(items)
    return items
  }, { maxBatch: 2, maxQueue: 1024, flushDelayMs: 60_000 })
  await Promise.all([queue.enqueue(1), queue.enqueue(2)])
  expect(batches).toEqual([[1, 2]])
})

test("a failing batch rejects every entry before the next batch starts", async () => {
  const firstCommit = Promise.withResolvers<void>()
  const batches: number[][] = []
  const queue = new MicroBatchQueue<number, number>(async (items) => {
    batches.push(items)
    if (items[0] === 1) await firstCommit.promise
    return items
  }, { maxBatch: 2, maxQueue: 2, flushDelayMs: 60_000 })
  const first = Promise.allSettled([queue.enqueue(1), queue.enqueue(2)])
  const next = Promise.all([queue.enqueue(3), queue.enqueue(4), queue.enqueue(5)])
  expect(batches).toEqual([[1, 2]])
  expect(queue.size).toBe(2)

  const error = new Error("commit failed")
  firstCommit.reject(error)
  expect(await first).toEqual([{ status: "rejected", reason: error }, { status: "rejected", reason: error }])
  expect(await next).toEqual([3, 4, 5])
  expect(batches).toEqual([[1, 2], [3, 4], [5]])
})

test("backpressure: enqueue waits at capacity instead of growing unbounded", async () => {
  let release!: () => void
  const gate = new Promise<void>((resolve) => { release = resolve })
  const queue = new MicroBatchQueue<number, number>(async (items) => {
    await gate
    return items
  }, { maxBatch: 1, maxQueue: 2, flushDelayMs: 1 })
  const first = queue.enqueue(1)
  const second = queue.enqueue(2)
  let thirdQueued = false
  const third = queue.enqueue(3).then((value) => { thirdQueued = true; return value })
  await new Promise((resolve) => setTimeout(resolve, 20))
  expect(queue.size).toBeLessThanOrEqual(2)
  expect(thirdQueued).toBe(false)
  release()
  expect(await Promise.all([first, second, third])).toEqual([1, 2, 3])
})

test("full batch of 64 admitted whole at maxQueue 64 (no reserved double-count)", async () => {
  let release!: () => void
  const gate = new Promise<void>((resolve) => { release = resolve })
  const batches: number[][] = []
  const queue = new MicroBatchQueue<number, number>(async (items) => { batches.push(items); await gate; return items },
    { maxBatch: 64, maxQueue: 64, flushDelayMs: 60_000 })
  const all = Array.from({ length: 64 }, (_, i) => queue.enqueue(i))
  await new Promise((resolve) => setTimeout(resolve, 20))
  expect(batches.map(batch => batch.length)).toEqual([64])
  release()
  expect(await Promise.all(all)).toEqual(Array.from({ length: 64 }, (_, i) => i))
})

test("backpressure: many waiters never exceed capacity", async () => {
  let release!: () => void
  const gate = new Promise<void>((resolve) => { release = resolve })
  let maxSize = 0
  const queue = new MicroBatchQueue<number, number>(async (items) => { await gate; return items },
    { maxBatch: 1, maxQueue: 2, flushDelayMs: 1 })
  const all = Array.from({ length: 10 }, (_, i) => queue.enqueue(i))
  const sampler = setInterval(() => { maxSize = Math.max(maxSize, queue.size) }, 1)
  await new Promise((resolve) => setTimeout(resolve, 30))
  release()
  expect(await Promise.all(all)).toEqual([0,1,2,3,4,5,6,7,8,9])
  clearInterval(sampler)
  expect(maxSize).toBeLessThanOrEqual(2)
})

test("freed slots go to FIFO waiters before new callers can claim them", async () => {
  const firstCommit = Promise.withResolvers<void>()
  const secondCommit = Promise.withResolvers<void>()
  const secondStarted = Promise.withResolvers<void>()
  const batches: number[][] = []
  let late: Promise<number> | undefined
  const queue = new MicroBatchQueue<number, number>(async (items) => {
    batches.push(items)
    if (items[0] === 1) await firstCommit.promise
    if (items[0] === 3) {
      late = queue.enqueue(9)
      secondStarted.resolve()
      await secondCommit.promise
    }
    return items
  }, { maxBatch: 2, maxQueue: 3, flushDelayMs: 60_000 })
  const writes = Promise.all([1, 2, 3, 4, 5, 6, 7, 8].map(item => queue.enqueue(item)))
  const drain = queue.flush()
  expect(queue.size).toBe(3)
  expect(batches).toEqual([[1, 2]])

  firstCommit.resolve()
  await secondStarted.promise
  // Two freed slots belong to 6 and 7; 8 and the newcomer must still wait.
  expect(queue.size).toBe(3)
  expect(queue.flush()).toBe(drain)
  expect(batches).toEqual([[1, 2], [3, 4]])

  secondCommit.resolve()
  await drain
  expect(await writes).toEqual([1, 2, 3, 4, 5, 6, 7, 8])
  expect(await late).toBe(9)
  expect(queue.size).toBe(0)
  expect(batches).toEqual([[1, 2], [3, 4], [5, 6], [7, 8], [9]])
})

test("commit failure does not free extra slots (64 rejected, capacity intact)", async () => {
  let fail = true
  let release!: () => void
  const gate = new Promise<void>((resolve) => { release = resolve })
  const queue = new MicroBatchQueue<number, number>(async (items) => {
    if (fail) throw new Error("commit failed")
    await gate
    return items
  }, { maxBatch: 64, maxQueue: 64, flushDelayMs: 1 })
  const rejected = await Promise.allSettled(Array.from({ length: 64 }, (_, i) => queue.enqueue(i)))
  expect(rejected.every(r => r.status === "rejected")).toBe(true)
  fail = false
  const admitted = Array.from({ length: 64 }, (_, i) => queue.enqueue(i))
  let extraDone = false
  const extra = queue.enqueue(999).then(v => { extraDone = true; return v })
  await new Promise((resolve) => setTimeout(resolve, 30))
  expect(queue.size).toBeLessThanOrEqual(64)
  expect(extraDone).toBe(false)
  release()
  expect(await Promise.all(admitted)).toEqual(Array.from({ length: 64 }, (_, i) => i))
  expect(await extra).toBe(999)
})

test("129 enqueue at maxQueue 64: pending exactly 64, 65th waits (discriminative)", async () => {
  let release!: () => void
  const gate = new Promise<void>((resolve) => { release = resolve })
  const batches: number[][] = []
  const queue = new MicroBatchQueue<number, number>(async (items) => { batches.push(items); await gate; return items },
    { maxBatch: 64, maxQueue: 64, flushDelayMs: 60_000 })
  const all = Array.from({ length: 129 }, (_, i) => queue.enqueue(i))
  await new Promise((resolve) => setTimeout(resolve, 30))
  // 64 in-flight (spliced into handler) + exactly 64 pending + 1 waiter.
  // <=64 would also pass a double-count bug admitting only 32; exact pins it.
  expect(batches.map(b => b.length)).toEqual([64])
  expect(queue.size).toBe(64)
  release()
  expect(await Promise.all(all)).toEqual(Array.from({ length: 129 }, (_, i) => i))
  expect(batches.map(b => b.length)).toEqual([64, 64, 1])
})

test("same queue: 64 rejection then 129 enqueue exact capacity (Astra P3 combined)", async () => {
  let fail = true
  let release!: () => void
  const gate = new Promise<void>((resolve) => { release = resolve })
  const batches: number[][] = []
  const queue = new MicroBatchQueue<number, number>(async (items) => {
    if (fail) throw new Error("commit failed")
    batches.push(items); await gate; return items
  }, { maxBatch: 64, maxQueue: 64, flushDelayMs: 60_000 })
  const rejected = await Promise.allSettled(Array.from({ length: 64 }, (_, i) => queue.enqueue(i)))
  expect(rejected.every(r => r.status === "rejected")).toBe(true)
  fail = false
  const all = Array.from({ length: 129 }, (_, i) => queue.enqueue(i))
  await new Promise((resolve) => setTimeout(resolve, 30))
  expect(batches.map(b => b.length)).toEqual([64])
  expect(queue.size).toBe(64)
  release()
  expect(await Promise.all(all)).toEqual(Array.from({ length: 129 }, (_, i) => i))
  expect(batches.map(b => b.length)).toEqual([64, 64, 1])
})
