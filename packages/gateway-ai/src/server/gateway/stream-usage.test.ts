import { expect, jest, test } from "bun:test"
import { collectStreamUsage, tapStreamUsage } from "./stream-usage"

const encoder = new TextEncoder()
const usage = encoder.encode('data: {"usage":{"prompt_tokens":12,"completion_tokens":3}}\n\n')
const done = encoder.encode("data: [DONE]\n\n")

test("stream accounting extends the idle deadline only on nonempty chunks", async () => {
  jest.useFakeTimers()
  let controller!: ReadableStreamDefaultController<Uint8Array>
  const [accounting, client] = new ReadableStream<Uint8Array>({ start(c) { controller = c } }).tee()
  const reader = client.getReader()
  try {
    let settled = false
    const result = collectStreamUsage(accounting).finally(() => { settled = true })
    jest.advanceTimersByTime(200_000)
    const firstByteAt = Date.now()
    controller.enqueue(usage)
    await reader.read()
    jest.advanceTimersByTime(100_000)
    controller.enqueue(new Uint8Array())
    await reader.read()
    expect(settled).toBe(false)
    jest.advanceTimersByTime(200_000)
    expect(await result).toMatchObject({ firstByteAt, usage: { input: 12, output: 3 }, completedNormally: false })
    // Timeout settles usage without closing or waiting for the client.
    controller.enqueue(done)
    expect((await reader.read()).value).toEqual(done)
  } finally {
    controller.close()
    jest.useRealTimers()
  }
})

test("stream accounting handles a terminal event split across chunks", async () => {
  const result = await collectStreamUsage(new ReadableStream({ start(c) {
    c.enqueue(usage)
    c.enqueue(done.subarray(0, 8))
    c.enqueue(done.subarray(8))
    c.close()
  } }))
  expect(result).toMatchObject({ completedNormally: true, terminalEventSeen: true, usage: { input: 12, output: 3 } })
})

test("usage tap is pull-driven: stalled client does not drain upstream", async () => {
  let pulls = 0
  const source = new ReadableStream<Uint8Array>({
    pull(controller) { pulls++; controller.enqueue(encoder.encode(`data: {"n":${pulls}}\n\n`)) },
  })
  const abort = new AbortController()
  const tapped = tapStreamUsage(source, "openai", undefined, abort)
  const reader = tapped.body.getReader()
  await Bun.sleep(20)
  expect(pulls).toBeLessThanOrEqual(1)
  const first = await reader.read()
  expect(first.done).toBe(false)
  await Bun.sleep(20)
  // One read may prefetch at most one further chunk; never an unbounded drain.
  expect(pulls).toBeLessThanOrEqual(2)
  await reader.cancel("client gone")
  expect(abort.signal.aborted).toBe(true)
  expect(await tapped.usage).toMatchObject({ completedNormally: false })
})

test("usage tap observes split terminal event and settles on close", async () => {
  const source = new ReadableStream<Uint8Array>({ start(c) {
    c.enqueue(usage); c.enqueue(done.subarray(0, 8)); c.enqueue(done.subarray(8)); c.close()
  } })
  const tapped = tapStreamUsage(source)
  expect(await new Response(tapped.body).text()).toContain("[DONE]")
  expect(await tapped.usage).toMatchObject({ completedNormally: true, terminalEventSeen: true, usage: { input: 12, output: 3 } })
})
