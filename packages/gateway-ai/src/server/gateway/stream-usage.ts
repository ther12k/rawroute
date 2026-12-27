import { createSseDecoder, StreamUsage, type ServiceTierProfile } from "@zenmux/rosetta-ai/rawroute"

export { isTerminalStreamEvent } from "@zenmux/rosetta-ai/rawroute"

export async function collectStreamUsage(body: ReadableStream<Uint8Array>, profile: ServiceTierProfile = "openai", chatChoiceCount?: number) {
  const reader = body.getReader()
  const stream = new StreamUsage(profile, chatChoiceCount)
  let readFailed = false
  const decoder = createSseDecoder(event => stream.observe(event))
  let firstByteAt: number | undefined
  const readTimeoutMs = 300_000
  let deadline = Date.now() + readTimeoutMs
  const fail = () => {
    readFailed = true
    // Cancel resolves the pending read, but its own promise can wait for the
    // client branch of the tee. Never block accounting on that branch.
    void reader.cancel().catch(() => undefined)
  }
  // Move the deadline on activity instead of racing a new timer per SSE chunk.
  const checkIdle = () => {
    const remaining = deadline - Date.now()
    if (remaining > 0) timer = setTimeout(checkIdle, remaining)
    else fail()
  }
  let timer = setTimeout(checkIdle, readTimeoutMs)
  try {
    while (true) {
      // A continuously ready queue (including empty chunks) can starve timers.
      if (Date.now() >= deadline) {
        fail()
        break
      }
      const next = await reader.read()
      if (next.done) break
      if (!next.value.byteLength) continue
      const now = Date.now()
      deadline = now + readTimeoutMs
      firstByteAt ??= now
      decoder.write(next.value)
    }
  } catch {
    // Preserve any usage observed before an upstream disconnect/timeout. The
    // caller will settle the remaining amount conservatively when needed.
    fail()
  } finally {
    clearTimeout(timer)
  }
  decoder.finish()
  return { ...stream.result(readFailed), firstByteAt }
}

export type CollectedStreamUsage = Awaited<ReturnType<typeof collectStreamUsage>>

/**
 * Pull-driven usage tap: replaces body.tee() + eager accounting reader.
 * The accounting decoder observes chunks only as the client pulls them, so a
 * slow/stalled client applies backpressure to the upstream instead of letting
 * the accounting branch drain it into an unbounded tee queue (finding #4).
 * One upstream read per downstream pull; no intermediate queue.
 */
export function tapStreamUsage(
  source: ReadableStream<Uint8Array>,
  profile: ServiceTierProfile = "openai",
  chatChoiceCount?: number,
  abort?: AbortController,
  idleTimeoutMs = 300_000,
): { body: ReadableStream<Uint8Array>; usage: Promise<CollectedStreamUsage> } {
  const reader = source.getReader()
  const stream = new StreamUsage(profile, chatChoiceCount)
  const decoder = createSseDecoder(event => stream.observe(event))
  let firstByteAt: number | undefined
  let settled = false
  let resolveUsage!: (value: CollectedStreamUsage) => void
  const usage = new Promise<CollectedStreamUsage>(resolve => { resolveUsage = resolve })
  let controller: ReadableStreamDefaultController<Uint8Array> | undefined
  const settle = (readFailed: boolean) => {
    if (settled) return
    settled = true
    clearTimeout(timer)
    try { decoder.finish() } catch { /* preserve observed usage */ }
    resolveUsage({ ...stream.result(readFailed), firstByteAt })
  }
  const onIdle = () => {
    // Same 300s idle bound the eager accounting reader enforced, now applied
    // to the client-visible stream: abort upstream, settle usage as failed.
    settle(true)
    abort?.abort(new Error("Provider response stream idle timeout."))
    void reader.cancel().catch(() => undefined)
    try { controller?.error(new Error("Provider response stream idle timeout.")) } catch { /* already closed */ }
  }
  let timer = setTimeout(onIdle, idleTimeoutMs)
  timer.unref?.()
  const body = new ReadableStream<Uint8Array>({
    start(output) { controller = output },
    async pull(output) {
      if (settled) return
      try {
        const next = await reader.read()
        if (settled) return
        if (next.done) {
          settle(false)
          output.close()
          return
        }
        if (next.value.byteLength) {
          const now = Date.now()
          firstByteAt ??= now
          clearTimeout(timer)
          timer = setTimeout(onIdle, idleTimeoutMs)
          timer.unref?.()
          decoder.write(next.value)
        }
        output.enqueue(next.value)
      } catch (error) {
        settle(true)
        try { output.error(error) } catch { /* already closed */ }
      }
    },
    async cancel(reason) {
      // Client disconnect cancels upstream and settles accounting with the
      // usage observed so far; never hang the budget reservation.
      settle(true)
      abort?.abort(reason)
      await reader.cancel(reason).catch(() => undefined)
    },
  }, { highWaterMark: 0 })
  return { body, usage }
}
