import { expect, test } from "bun:test"
import { readProbeOutcome } from "./gateway"

const sse = (body: string) => new Response(body, { status: 200, headers: { "content-type": "text/event-stream" } })

test("200 SSE response.failed is failed, not verified", async () => {
  const r = await readProbeOutcome(sse('data: {"type":"response.failed","response":{"error":{"message":"policy rejected"}}}\n\n'))
  expect(r.outcome).toBe("failed")
})
test("200 SSE completed is verified and cancels upstream", async () => {
  let cancelled = false
  const stream = new ReadableStream({ start(c) { c.enqueue(new TextEncoder().encode('data: {"type":"response.completed"}\n\n')) }, cancel() { cancelled = true } })
  const r = await readProbeOutcome(new Response(stream, { status: 200 }))
  expect(r.outcome).toBe("verified"); expect(cancelled).toBe(true)
})
test("byte cap and timeout are inconclusive, never verified", async () => {
  expect((await readProbeOutcome(sse("x".repeat(100)), { maxBytes: 10 })).outcome).toBe("inconclusive")
  const hanging = new ReadableStream({ start() {} })
  expect((await readProbeOutcome(new Response(hanging), { timeoutMs: 20 })).outcome).toBe("inconclusive")
})
test("empty 200 body inconclusive, json error failed", async () => {
  expect((await readProbeOutcome(new Response(""))).outcome).toBe("inconclusive")
  expect((await readProbeOutcome(Response.json({ error: { message: "no" } }))).outcome).toBe("failed")
})

test("literal [DONE]/finish_reason in content and EOF without terminal are inconclusive", async () => {
  const content = 'data: {"choices":[{"delta":{"content":"say [DONE] finish_reason stop"}}]}\n\n'
  expect((await readProbeOutcome(sse(content))).outcome).toBe("inconclusive")
  expect((await readProbeOutcome(sse("hello world"))).outcome).toBe("inconclusive")
  expect((await readProbeOutcome(sse('data: [DONE]\n\n'))).outcome).toBe("verified")
  expect((await readProbeOutcome(sse('data: {"choices":[{"finish_reason":"stop"}]}\n\n'))).outcome).toBe("verified")
})

test("queued JSON and finish_reason error are never verified", async () => {
  expect((await readProbeOutcome(Response.json({ id: "resp_1", status: "queued", output: [] }))).outcome).toBe("inconclusive")
  expect((await readProbeOutcome(Response.json({ id: "resp_1", status: "in_progress" }))).outcome).toBe("inconclusive")
  expect((await readProbeOutcome(sse('data: {"choices":[{"finish_reason":"error"}]}\n\n'))).outcome).toBe("failed")
  expect((await readProbeOutcome(Response.json({ choices: [{ finish_reason: "error" }] }))).outcome).toBe("failed")
  expect((await readProbeOutcome(Response.json({ id: "resp_1", status: "completed", output: [] }))).outcome).toBe("verified")
})

test("content_filter finish then [DONE] is failed, not verified", async () => {
  const r = await readProbeOutcome(sse('data: {"choices":[{"finish_reason":"content_filter"}]}\n\ndata: [DONE]\n\n'))
  expect(r.outcome).toBe("failed")
})
test("response.incomplete then [DONE] is failed, not verified", async () => {
  const r = await readProbeOutcome(sse('data: {"type":"response.incomplete","response":{"status":"incomplete"}}\n\ndata: [DONE]\n\n'))
  expect(r.outcome).toBe("failed")
})

test("SSE event name error/response.failed beats success data payload", async () => {
  const stop = 'data: {"choices":[{"finish_reason":"stop"}]}\n\n'
  expect((await readProbeOutcome(sse("event: error\n"+stop))).outcome).toBe("failed")
  expect((await readProbeOutcome(sse("event: response.failed\n"+'data: {"type":"response.completed","response":{"status":"completed"}}\n\n'))).outcome).toBe("failed")
  expect((await readProbeOutcome(sse("event: response.completed\n"+'data: {"type":"response.completed","response":{"status":"completed"}}\n\n'))).outcome).toBe("verified")
})
