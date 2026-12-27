import { beforeEach, expect, test } from "bun:test"
import { DEFAULT_WORKSPACE_ID } from "@rawroute/platform/contracts/workspace"
import { closeLocalDatabase } from "@rawroute/platform/server/database"
import { configurePlatformServer, resetWorkspacesForTests } from "@rawroute/platform/server/runtime"
import { runInWorkspace } from "@rawroute/platform/server/workspace-context"
import { resetAnalyticsForTests } from "../analytics"
import { _resetMemoryBackend, upsertModel, upsertProvider, upsertProviderApiKey } from "../store"
import { ensureRetryableContract, normalizeRoutingFailure, proxyGatewayRequestInWorkspace } from "./gateway"

const workspace = { id: DEFAULT_WORKSPACE_ID, storageMode: "scoped" as const }

beforeEach(async () => {
  await closeLocalDatabase()
  Object.assign(process.env, { NODE_ENV: "test", STORAGE_BACKEND: "memory", SQLITE_PATH: ":memory:" })
  _resetMemoryBackend()
  resetAnalyticsForTests()
  configurePlatformServer({ identity: { initialize: () => {}, changed: () => {} }, participants: [] })
  await resetWorkspacesForTests()
})

function post(path: string, body: Record<string, unknown>) {
  return runInWorkspace(workspace, () => proxyGatewayRequestInWorkspace(new Request(`http://rawroute.test${path}`, {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
  }), path, { id: "synthetic-key" }))
}

test("retryable contract over HTTP routes: continuation 404, model resolution, unsupported route", async () => {
  await runInWorkspace(workspace, async () => {
    const provider = await upsertProvider({ name: "syn", prefix: "syn", baseUrl: "https://syn.synthetic.invalid/v1", protocol: "openai-responses", authType: "bearer", headers: {}, enabled: true })
    await upsertProviderApiKey(provider.id, { name: "syn", key: "synthetic-credential", enabled: true })
    await upsertModel(provider.id, { gatewayModelId: "syn/model", name: "syn", upstreamModel: "syn/model", enabled: true })
  })
  const continuation = await post("/v1/responses", { model: "syn/model", previous_response_id: "resp_foreign_or_expired", input: "continue", store: true })
  expect(continuation.status).toBe(404)
  expect(continuation.headers.get("x-rawroute-retryable")).toBe("0")
  expect((await continuation.json()).error).toMatchObject({ code: "previous_response_not_found", retryable: false })

  const unknownModel = await post("/v1/chat/completions", { model: "nope/model", messages: [{ role: "user", content: "hi" }] })
  expect(unknownModel.headers.get("x-rawroute-retryable")).toBe("0")
  expect((await unknownModel.json()).error.retryable).toBe(false)

  const unsupported = await post("/v1/unknown-route", { model: "syn/model" })
  expect(unsupported.status).toBe(404)
  expect(unsupported.headers.get("x-rawroute-retryable")).toBe("0")
  expect((await unsupported.json()).error.retryable).toBe(false)
})

test("ensureRetryableContract: typed class wins, terminal wins, existing marker preserved", async () => {
  const opaque408 = await ensureRetryableContract(Response.json({ error: { message: "timeout" } }, { status: 408 }))
  expect(opaque408.headers.get("x-rawroute-retryable")).toBe("1")
  expect((await opaque408.json()).error.retryable).toBe(true)

  const drain = await ensureRetryableContract(Response.json({ error: { message: "Gateway is draining requests for maintenance.", code: "gateway_draining", retryable: true } }, { status: 503, headers: { "x-rawroute-retryable": "1" } }))
  expect(drain.headers.get("x-rawroute-retryable")).toBe("1")

  const terminal = await ensureRetryableContract(Response.json({ error: { message: "gone" } }, { status: 503, headers: { "x-rawroute-combo-terminal": "1" } }))
  expect(terminal.headers.get("x-rawroute-retryable")).toBe("0")
  expect((await terminal.json()).error.retryable).toBe(false)
})

test("503 from normalizeRoutingFailure carries header and body retryable consistently", async () => {
  const normalized = await normalizeRoutingFailure(Response.json(
    { error: { code: "model_cooldown", message: "cooldown is still active" } }, { status: 429 }))
  expect(normalized.status).toBe(503)
  const ensured = await ensureRetryableContract(normalized)
  expect(ensured.headers.get("x-rawroute-retryable")).toBe("1")
  expect((await ensured.json()).error.retryable).toBe(true)
  const headerOnly = await ensureRetryableContract(Response.json(
    { error: { message: "draining" } }, { status: 503, headers: { "x-rawroute-retryable": "1" } }))
  expect((await headerOnly.json()).error.retryable).toBe(true)
})
