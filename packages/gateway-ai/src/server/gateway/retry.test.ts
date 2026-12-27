import { expect, test } from "bun:test"
import { classifyUpstreamFailure, GatewayRetry } from "./retry"

test("a model rejection blocks untried credentials only for that workspace, provider and model", () => {
  const retry = new GatewayRetry()
  const first = retry.key("owner", "provider", "model", "first")
  const next = retry.key("owner", "provider", "model", "next")
  expect(retry.canDispatch(next)).toBe(true)
  retry.dispatched(first)
  retry.failed(first, 400, new Headers(), "non-retryable")
  expect(retry.canDispatch(next)).toBe(false)
  expect(retry.canDispatch(retry.key("other", "provider", "model", "next"))).toBe(true)
  expect(retry.canDispatch(retry.key("owner", "other", "model", "next"))).toBe(true)
  expect(retry.canDispatch(retry.key("owner", "provider", "other", "next"))).toBe(true)
})

test("typed quota and rate-limit outrank request-invalid wording (Astra 89)", () => {
  const invalid = "request invalid: max_tokens value exceeds limit"
  expect(classifyUpstreamFailure(429, JSON.stringify({ error: { code: "rate_limit_exceeded", message: "requests per minute exceeded; " + invalid } }))).toBe("retryable")
  expect(classifyUpstreamFailure(429, JSON.stringify({ error: { code: "quota_exceeded", message: invalid } }))).toBe("quota")
  expect(classifyUpstreamFailure(400, JSON.stringify({ error: { code: "quota_exceeded", message: invalid } }))).toBe("quota")
  // Quota class keeps alternate credential dispatchable.
  const retry = new GatewayRetry()
  const first = retry.key("owner", "provider", "model", "first")
  const next = retry.key("owner", "provider", "model", "next")
  retry.dispatched(first)
  retry.failed(first, 400, new Headers(), "quota")
  expect(retry.canDispatch(next)).toBe(true)
  // Pure request-invalid stays non-retryable.
  expect(classifyUpstreamFailure(400, JSON.stringify({ error: { message: invalid } }))).toBe("non-retryable")
})
