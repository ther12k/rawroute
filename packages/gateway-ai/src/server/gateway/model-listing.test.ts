import { expect, test } from "bun:test"
import { runInWorkspace } from "@rawroute/platform/server/workspace-context"
import { catalogModels } from "../../contracts/catalog"
import type { Model, Provider, ProviderApiKey, SharedModelView } from "../../contracts/domain"
import { observeRealtime, realtimeCatalog } from "../codex/realtime-access"
import { imageCatalog } from "./images"
import { gatewayModelListing } from "./model-listing"

test("public listing preserves catalog order, target identity and current share and Codex access", () => {
  runInWorkspace({ id: "listing", storageMode: "scoped" }, () => {
    const createdAt = "2025-01-01T00:00:00Z"
    const provider: Provider = { id: "p", name: "P", prefix: "p", enabled: true, protocol: "openai-chat", createdAt,
      authType: "bearer", baseUrl: "", headers: {}, apiKeyCount: 1, enabledApiKeyCount: 1, modelCount: 0, enabledModelCount: 0 }
    const codex = { ...provider, id: "c", prefix: "codex" }
    const providers = [provider, codex]
    const account: ProviderApiKey = { id: "key", providerId: "c", key: "", name: "", accountId: "a", credentialKind: "codex-oauth", enabled: true, createdAt }
    const accounts = [account]
    const model: Model = { id: "doc", gatewayModelId: "public", providerId: "p", name: "", enabled: true, upstreamModel: "up", createdAt }
    const models: Model[] = [model, { ...model, id: "public", gatewayModelId: "shadow", enabled: false },
      { ...model, id: "gone", gatewayModelId: "", source: "discovered", discovery: { stale: true, accountIds: [] } },
      { ...model, id: "live", gatewayModelId: "codex/gpt-realtime", providerId: "c", enabled: false },
      { ...model, id: "image", gatewayModelId: "codex/gpt-image-2", providerId: "c" }]
    const aliases = ["public", "doc", "gone", "shared"].map(id => ({ id, alias: `alias-${id}`, name: "", targetModelId: id,
      sharedModelId: id === "shared" ? "grant" : undefined, createdAt }))
    const combos = ["alias-doc", "public", "shared"].map(id => ({ id, combo: `combo-${id}`, name: "", createdAt,
      members: [{ modelId: id, sharedModelId: id === "shared" ? "grant" : undefined }] }))
    const shares = [{ id: "grant", status: "active" } as SharedModelView]
    function check() {
      const rows = realtimeCatalog(codex, models, accounts)
      const images = imageCatalog(providers, models, accounts)
      const expected = catalogModels(providers, models, aliases, combos, shares).filter(entry => !images.some(image => image.id === entry.id) &&
        (!["openai-realtime", "openai-audio"].includes(entry.protocol) || rows.some(row => row.id === entry.id && row.status !== "unavailable")))
      expect(gatewayModelListing(providers, models, aliases, combos, shares, accounts)).toEqual([...expected, ...images])
    }
    check()
    shares[0].status = "paused"
    observeRealtime(account, "gpt-realtime-mini", false)
    model.enabled = false
    check()
    account.enabled = false
    check()
  })
})

test("listing protocol follows protocolOverride and first available combo member", () => {
  const createdAt = "2025-01-01T00:00:00Z"
  const provider: Provider = { id: "p", name: "P", prefix: "p", enabled: true, protocol: "openai-chat", createdAt,
    authType: "bearer", baseUrl: "", headers: {}, apiKeyCount: 1, enabledApiKeyCount: 1, modelCount: 0, enabledModelCount: 0 }
  const base: Model = { id: "a", gatewayModelId: "p/a", providerId: "p", name: "", enabled: true, upstreamModel: "a", createdAt, protocolOverride: "openai-responses" }
  const disabled: Model = { ...base, id: "b", gatewayModelId: "p/b", upstreamModel: "b", enabled: false, protocolOverride: "anthropic-messages" }
  const combos = [{ id: "c1", combo: "combo-x", name: "", createdAt, members: [{ modelId: "b" }, { modelId: "a" }] }]
  const rows = gatewayModelListing([provider], [base, disabled], [], combos, [], [])
  expect(rows.find(row => row.id === "p/a")?.protocol).toBe("openai-responses")
  // First member disabled (anthropic) -> first available member protocol wins.
  expect(rows.find(row => row.id === "combo-x")?.protocol).toBe("openai-responses")
})

test("listing carries reasoning efforts and honest unknown context", () => {
  const createdAt = "2025-01-01T00:00:00Z"
  const provider: Provider = { id: "p", name: "P", prefix: "p", enabled: true, protocol: "openai-chat", createdAt,
    authType: "bearer", baseUrl: "", headers: {}, apiKeyCount: 1, enabledApiKeyCount: 1, modelCount: 0, enabledModelCount: 0 }
  const model: Model = { id: "a", gatewayModelId: "p/a", providerId: "p", name: "", enabled: true, upstreamModel: "a", createdAt }
  const row = gatewayModelListing([provider], [model], [], [], [], [])[0]!
  expect(row.reasoning_efforts).toBeUndefined()
  const proven = gatewayModelListing([provider], [{ ...model, requestDefaults: { reasoning: { mode: "override", effort: "high" } } }], [], [], [], [])[0]!
  expect(proven.reasoning_efforts).toEqual(["high"]) // default high proves only high, not all seven
  expect(row.context_limit).toBeNull()
})

test("combo member alias resolves target protocol; audio/realtime have no reasoning", () => {
  const createdAt = "2025-01-01T00:00:00Z"
  const provider: Provider = { id: "p", name: "P", prefix: "p", enabled: true, protocol: "openai-chat", createdAt,
    authType: "bearer", baseUrl: "", headers: {}, apiKeyCount: 1, enabledApiKeyCount: 1, modelCount: 0, enabledModelCount: 0 }
  const model: Model = { id: "a", gatewayModelId: "p/a", providerId: "p", name: "", enabled: true, upstreamModel: "a", createdAt, protocolOverride: "anthropic-messages" }
  const aliases = [{ id: "al", alias: "alias-a", name: "", targetModelId: "a", createdAt }]
  const combos = [{ id: "c", combo: "combo-alias", name: "", createdAt, members: [{ modelId: "alias-a" }] }]
  const rows = gatewayModelListing([provider], [model], aliases, combos, [], [])
  expect(rows.find(row => row.id === "combo-alias")?.protocol).toBe("anthropic-messages")
  expect(rows.filter(row => ["openai-audio", "openai-realtime"].includes(row.protocol)).every(row => row.reasoning_efforts === undefined)).toBe(true)
})
