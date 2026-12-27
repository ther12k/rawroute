import { audioModels, builtInCodexModels, modelUnavailable } from "../../contracts/catalog"
import type { Model, ModelAlias, ModelCombo, Provider, ProviderApiKey, SharedModelView } from "../../contracts/domain"
import { realtimeCatalog } from "../codex/realtime-access"
import { imageCatalog } from "./images"

const liveIds = new Set(builtInCodexModels.map(id => `codex/${id}`))
const liveUpstreams = new Set(builtInCodexModels)
const audioUpstreams = new Set(audioModels)

/** Project the public catalog without building dashboard rows, labels and member arrays. */
export function gatewayModelListing(providers: Provider[], models: Model[], aliases: ModelAlias[], combos: ModelCombo[], shares: SharedModelView[], accounts: ProviderApiKey[]) {
  const providersById = new Map(providers.map(provider => [provider.id, provider]))
  const codex = providers.find(provider => provider.prefix === "codex")
  const images = imageCatalog(providers, models, accounts)
  const liveModels: Model[] = []
  const data: Array<{ id: string; object: "model"; created: number; owned_by: string; protocol: string; reasoning_efforts?: string[]; context_limit?: number | null }> = []
  function protocolOf(model: Model | undefined, provider?: Provider) {
    // Match inference (model-resolution): override wins except codex provider.
    return (provider?.prefix === "codex" ? provider.protocol : model?.protocolOverride ?? provider?.protocol) || "openai-chat"
  }
  const reasoningEfforts = ["none", "minimal", "low", "medium", "high", "xhigh", "max"]
  function append(id: string, createdAt: string, provider?: Provider, protocol?: string, model?: Model) {
    if (liveIds.has(id) || images.some(image => image.id === id)) return
    // Only advertise reasoning when operator-configured defaults prove the
    // model accepts it; audio/realtime/image never get reasoning_efforts.
    const proven = Boolean(model?.requestDefaults?.reasoning)
    data.push({ id, object: "model", created: Math.floor(Date.parse(createdAt) / 1000), owned_by: provider?.prefix || "rawroute", protocol: protocol || provider?.protocol || "openai-chat", ...(proven ? { reasoning_efforts: reasoningEfforts } : {}), context_limit: null })
  }

  // Only index referenced names. Both document and gateway IDs resolve last-wins,
  // even when a disabled record shadows an earlier available one.
  const targets = new Map<string, Model | undefined>()
  for (const alias of aliases) targets.set(alias.targetModelId, undefined)
  for (const combo of combos) for (const member of combo.members) if (!member.sharedModelId) targets.set(member.modelId, undefined)
  function available(model: Model | undefined, provider = model && providersById.get(model.providerId)) {
    return model?.enabled && provider?.enabled && !modelUnavailable(model) &&
      !(provider.prefix === "codex" && (liveUpstreams.has(model.upstreamModel) || liveIds.has(model.gatewayModelId || model.id)))
  }
  for (const model of models) {
    const id = model.gatewayModelId || model.id
    if (targets.size) {
      if (targets.has(model.id)) targets.set(model.id, model)
      if (targets.has(id)) targets.set(id, model)
    }
    if (codex && liveIds.has(id)) liveModels.push(model)
    const provider = providersById.get(model.providerId)
    if (available(model, provider)) append(id, model.createdAt, provider, protocolOf(model, provider), model)
  }
  const activeShares = new Map(shares.map(share => [share.id, share.status === "active"]))
  const availableAliases = new Set<string>()
  for (const alias of aliases) {
    const target = targets.get(alias.targetModelId)
    if (alias.sharedModelId ? activeShares.get(alias.sharedModelId) : available(target)) {
      availableAliases.add(alias.alias)
      append(alias.alias, alias.createdAt, target && providersById.get(target.providerId), protocolOf(target, target && providersById.get(target.providerId)), target)
    }
  }
  for (const combo of combos) {
    const firstAvailable = combo.members.find(member => member.sharedModelId ? activeShares.get(member.sharedModelId) :
      availableAliases.has(member.modelId) || available(targets.get(member.modelId)))
    if (!firstAvailable) continue
    // First enabled/available member decides; shared members have no local protocol.
    const aliasTarget = aliases.find(alias => alias.alias === firstAvailable.modelId && !alias.sharedModelId)
    const memberModel = firstAvailable.sharedModelId ? undefined : targets.get(firstAvailable.modelId)
      || (aliasTarget ? targets.get(aliasTarget.targetModelId) : undefined)
      || models.find(model => (model.gatewayModelId || model.id) === firstAvailable.modelId && available(model))
    append(combo.combo, combo.createdAt, undefined,
      memberModel ? protocolOf(memberModel, providersById.get(memberModel.providerId)) : "openai-chat", memberModel)
  }
  if (codex && codex.enabled && codex.enabledApiKeyCount > 0 && accounts.length) {
    const created = Math.floor(Date.parse(codex.createdAt) / 1000)
    for (const row of realtimeCatalog(codex, liveModels, accounts)) {
      if (row.status !== "unavailable") data.push({ id: row.id, object: "model", created, owned_by: "codex", protocol: audioUpstreams.has(row.model) ? "openai-audio" : "openai-realtime", context_limit: null })
    }
  }
  data.push(...images)
  return data
}
