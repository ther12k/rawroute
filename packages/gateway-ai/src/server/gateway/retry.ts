import { confirmedLimitError, providerFailureKind, routingErrorCode, routingErrorMessage } from "@zenmux/rosetta-ai/rawroute"

const MAX_DISPATCHES = 24
// Never burn all 24 dispatches on one credential/target (P1: invalid key
// retried 24x over ~83s). Quota-probe patience stays, bounded per target.
const MAX_PER_TARGET = 8
const BACKOFF_MS = [500, 1_000, 2_000, 4_000] as const
const CONCURRENCY_POLL_MS = [250, 500, 1_000] as const
const WEEKDAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]
const LONG_WEEKDAYS = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]

type Target = { count: number; nonQuotaCount: number; normalAt: number; hintAt: number; hintDelay: number; patience: number; probePending: boolean }

export type UpstreamFailureClass = "quota" | "credential" | "retryable" | "non-retryable"

export type GatewayRetryOptions = {
  inputTokens?: number
  /** Injectable clock and jitter source for deterministic policy tests. */
  now?: () => number
  random?: () => number
  wait?: (milliseconds: number, signal: AbortSignal) => Promise<void>
}

export type FailureScope = "credential" | "model" | "request"

/** Extract bounded human message text from a provider error body. */
function failureMessage(body: Uint8Array | string): string {
  const text = (typeof body === "string" ? body : new TextDecoder().decode(body)).slice(0, 8192)
  try {
    const payload: unknown = JSON.parse(text)
    const messages: string[] = []
    const walk = (value: unknown, depth: number) => {
      if (depth > 5 || messages.length > 8) return
      if (typeof value === "string") { messages.push(value); return }
      if (!value || typeof value !== "object") return
      const record = value as Record<string, unknown>
      for (const field of ["message", "detail", "error", "details"]) walk(record[field], depth + 1)
    }
    walk(payload, 0)
    if (messages.length) return messages.join(". ").toLowerCase()
  } catch { /* raw text body */ }
  return text.toLowerCase()
}

/**
 * One scope decision for every consumer (classifier + quarantine), clause by
 * clause — not per-case regex variations. A clause is credential-wide only
 * when a credential noun is revoked/disabled/invalid without a model scope
 * in that same clause; a separate clause (split on . ; : or newline) is
 * judged on its own, so "Access to model A denied: API key revoked"
 * quarantines while "API key revoked for model A" stays model-scoped.
 * Request-parameter clauses (max_tokens invalid) are request scope, never
 * credential: "token" inside max_tokens is a parameter name, not a credential.
 */
export function failureScope(body: Uint8Array | string): FailureScope | undefined {
  const clauses = failureMessage(body).split(/[.;:\n]/).map(clause => clause.trim()).filter(Boolean)
  let scope: FailureScope | undefined
  for (const clause of clauses) {
    const modelScoped = /\bmodel\b/.test(clause)
      && /(denied|disabled|not permitted|not enabled|not available|no access|revoked|suspended|deactivated|terminated|access)/.test(clause)
    const credentialWide = !modelScoped
      && /(api[ _-]?key|credential|account|\btoken\b|\bkey\b)[^"]{0,60}(revoked|suspended|deactivated|terminated|disabled|invalid|expired|closed)/.test(clause)
    const requestInvalid = /(max[_ ]?tokens?|temperature|top[_ ]?p|parameter|field|value|request)[^"]{0,60}(invalid|must|exceed|too (large|small|long)|out of range|not supported)/.test(clause)
      || /(invalid|unsupported)[^"]{0,40}(max[_ ]?tokens?|parameter|field|value|request)/.test(clause)
    if (credentialWide) return "credential"
    if (modelScoped) scope = "model"
    else if (requestInvalid && !scope) scope = "request"
  }
  return scope
}

/** Classifies only bounded provider error bodies; opaque errors use their status. */
export function classifyUpstreamFailure(status: number, body: Uint8Array | string): UpstreamFailureClass {
  if (status === 402) return "quota"
  if (status < 400 || status > 599) return "non-retryable"
  const fallback = status === 408 || status === 409 || status === 425 || status === 429 || status >= 500
    ? "retryable" : "non-retryable"
  // Typed quota / rate-limit wins over request-invalid wording in the same
  // body (Astra 89): 429 requests-per-minute stays retryable and
  // quota_exceeded (400 or 429) stays quota so an alternate credential is
  // tried, even when the message also says the request was invalid.
  const typed = providerFailureKind(body)
  if (typed === "quota") return "quota"
  const text = (typeof body === "string" ? body : new TextDecoder().decode(body)).slice(0, 8192)
  let payload: unknown
  try { payload = JSON.parse(text) } catch { payload = undefined }
  const code = payload === undefined ? undefined : routingErrorCode(payload)
  const message = payload === undefined ? text.toLowerCase() : routingErrorMessage(payload).toLowerCase()
  if (confirmedLimitError(code, message)) {
    return /quota|usage_limit|insufficient/.test(code || "") || /quota exceeded|insufficient quota/.test(message) ? "quota" : "retryable"
  }
  const scope = failureScope(body)
  // Request-parameter invalid (400 max_tokens) is never a credential failure,
  // even if a typed code or the word "token" appears in the body.
  if (scope === "request") return "non-retryable"
  if (typed) return typed
  // Untyped credential/model bodies: 403 {"message":"API key revoked"} has no
  // code/type, so providerFailureKind misses it. Same scope decision as the
  // quarantine path, auth-ish statuses only.
  if ((status === 400 || status === 401 || status === 403 || status === 422) && scope) return "credential"
  return fallback
}

/** Request-local retry and admission pacing. */
export class GatewayRetry {
  private readonly now: () => number
  private readonly random: () => number
  private readonly wait: (milliseconds: number, signal: AbortSignal) => Promise<void>
  private readonly targets = new Map<string, Target>()
  private dispatches = 0
  private cursor: string | undefined
  private wakeTarget: string | undefined
  private inputTokens: number
  private allowance = 120_000
  private pinned: string | undefined
  private pinnedMember: number | undefined
  private lastFailure: Response | undefined
  private rpmWakeAt: number | undefined
  private rpmWakeUsed = false
  private concurrencyPolls = 0
  private concurrencyBlocked = false
  private readonly admissionBlockedTargets = new Set<string>()
  private stopReasonValue = "no_retryable_targets"
  round = 0
  private readonly blocked = new Set<string>()
  private readonly invalidModels = new Set<string>()
  private readonly blockedCredentials = new Set<string>()

  private credentialKey(key: string) {
    try {
      const parts: unknown = JSON.parse(key)
      return Array.isArray(parts) && parts.length >= 4 ? JSON.stringify([parts[0], parts[1], parts[3]]) : undefined
    } catch { return undefined }
  }

  private modelKey(key: string) {
    try {
      const parts: unknown = JSON.parse(key)
      return Array.isArray(parts) ? JSON.stringify(parts.slice(0, 3)) : key
    } catch { return key }
  }

  constructor(options: GatewayRetryOptions = {}) {
    this.now = options.now || Date.now
    this.random = options.random || Math.random
    this.inputTokens = options.inputTokens ?? 0
    this.wait = options.wait || ((milliseconds, signal) => new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => { signal.removeEventListener("abort", abort); resolve() }, milliseconds)
      const abort = () => { clearTimeout(timer); reject(signal.reason) }
      signal.addEventListener("abort", abort, { once: true })
      if (signal.aborted) abort()
    }))
  }

  get count() { return this.dispatches }
  rememberFailure(response: Response) { this.lastFailure = response }
  previousFailure() { return this.lastFailure?.clone() }
  setInputTokens(inputTokens: number) { this.inputTokens = inputTokens }
  key(owner: string, provider: string, model: string, credential: string) {
    return JSON.stringify([owner, provider, model, credential])
  }

  private readyAt(target: Target) {
    if (target.count < 2 || this.allowance <= 0) return target.normalAt
    return Math.max(target.normalAt, Math.min(target.hintAt, target.hintAt - target.hintDelay + target.patience))
  }

  canDispatch(key: string) {
    if (this.pinned && this.pinned !== key) return false
    if (this.dispatches >= MAX_DISPATCHES || this.blocked.has(key) || this.admissionBlockedTargets.has(key)) return false
    const credential = this.credentialKey(key)
    if (credential && this.blockedCredentials.has(credential)) return false
    if ((this.targets.get(key)?.nonQuotaCount || 0) >= MAX_PER_TARGET) return false
    // Only decode credential keys after a model-wide rejection in this request.
    if (this.invalidModels.size && this.invalidModels.has(this.modelKey(key))) return false
    const target = this.targets.get(key)
    if (!target) return true
    if (this.round === 0 || target.normalAt > this.now()) return false
    if (this.wakeTarget === key) return true
    const successor = this.orderedTargets([...this.targets.keys()]).find(candidate => {
      const item = this.targets.get(candidate)!
      return (!this.pinned || this.pinned === candidate) && !this.blocked.has(candidate) && !this.admissionBlockedTargets.has(candidate)
        && (item.count < 2 || this.readyAt(item) <= item.normalAt || this.readyAt(item) <= this.now())
    })
    return (this.readyAt(target) <= this.now() || this.allowance <= 0) && (successor === undefined || successor === key || this.targets.get(successor)!.normalAt <= this.now())
  }

  hasDispatched(keys: string[]) { return keys.some(key => this.targets.has(key)) }

  /** Rotate a caller's stable scheduler order after the most recent dispatch. */
  orderedTargets(keys: string[]) {
    const index = this.cursor === undefined ? -1 : keys.indexOf(this.cursor)
    return index < 0 ? keys : [...keys.slice(index + 1), ...keys.slice(0, index + 1)]
  }

  /** Identify an affinity wait; callers must perform fresh admission afterwards. */
  preferredProbe(keys: string[]) {
    if (!this.cursor || !keys.includes(this.cursor) || this.blocked.has(this.cursor) || this.admissionBlockedTargets.has(this.cursor)) return undefined
    const target = this.targets.get(this.cursor)
    if (!target || target.patience !== 60_000 || (this.pinned && this.pinned !== this.cursor)) return undefined
    if (target.probePending) return this.cursor
    return target.count >= 2 && target.hintDelay > 0 && target.hintDelay <= target.patience && this.readyAt(target) - this.now() <= this.allowance ? this.cursor : undefined
  }

  async waitForProbe(key: string, signal: AbortSignal, keys: string[] = [key]) {
    const target = this.targets.get(key)
    if (!target || this.preferredProbe([key]) !== key || this.dispatches >= MAX_DISPATCHES) return false
    if (signal.aborted) throw signal.reason
    const now = this.now()
    const ordinaryAt = Math.min(...keys.filter(candidate => candidate !== key && (!this.pinned || this.pinned === candidate) && !this.blocked.has(candidate) && !this.admissionBlockedTargets.has(candidate)).map(candidate => this.targets.get(candidate)?.normalAt ?? now), target.normalAt)
    const preferredAt = target.count === 1 ? target.normalAt : this.readyAt(target)
    const extra = Math.max(0, preferredAt - Math.max(now, ordinaryAt))
    if (extra > this.allowance) return false
    const delay = Math.ceil(Math.max(0, preferredAt - now))
    if (delay) await this.wait(delay, signal)
    this.allowance -= extra
    this.wakeTarget = key
    this.round++
    return !signal.aborted
  }

  dispatched(key: string) {
    const target = this.targets.get(key)
    this.targets.set(key, { count: (target?.count || 0) + 1, nonQuotaCount: target?.nonQuotaCount || 0, normalAt: 0, hintAt: 0, hintDelay: 0, patience: target?.patience ?? (this.inputTokens >= 80_000 ? 60_000 : 15_000), probePending: false })
    this.cursor = key
    this.wakeTarget = undefined
    this.dispatches++
    this.rpmWakeUsed = false
    this.rpmWakeAt = undefined
  }

  block(key: string) { this.blocked.add(key) }
  pin(key: string) { this.pinned = key }
  get isPinned() { return this.pinned !== undefined }
  useMember(index: number) { return this.pinnedMember === undefined || this.pinnedMember === index }
  rememberMember(index: number) { if (this.isPinned && this.pinnedMember === undefined) this.pinnedMember = index }
  readyTargets() { return this.orderedTargets([...this.targets.keys()]).filter(key => this.canDispatch(key)) }
  retireReady(keys: string[]) { for (const key of keys) this.blocked.add(key) }
  retireUnadmittedReady(keys: string[]) { this.retireReady(keys.filter(key => !this.admissionBlockedTargets.has(key))) }
  stopReason() { return this.stopReasonValue }

  scheduleAdmission(reason: "rpm_limit" | "concurrency_limit" | "mixed_limits", retryAfterMs: number | undefined, targetKeys: string[] = []) {
    for (const key of targetKeys) this.admissionBlockedTargets.add(key)
    if (reason !== "concurrency_limit" && !this.rpmWakeUsed && retryAfterMs !== undefined && retryAfterMs >= 0) {
      this.rpmWakeAt = Math.min(this.rpmWakeAt ?? Number.POSITIVE_INFINITY, this.now() + retryAfterMs)
    }
    if (reason !== "rpm_limit") this.concurrencyBlocked = true
  }

  failed(key: string, status: number, headers: Headers, failureClass?: UpstreamFailureClass, body?: Uint8Array | string) {
    const target = this.targets.get(key)
    if (!target) return false
    // Credential failures fail fast (Neon): static-key 401 quarantines the
    // credential for this request across models, never same-key retry.
    // OAuth refresh happens before dispatch (expired-session check), so an
    // in-request 401 means refresh already failed or key is dead: fail over.
    if (status === 401 || ((status === 400 || status === 403 || status === 422) && failureClass === "credential")) {
      this.block(key)
      // Credential-wide ban only on credential scope; model scope (422/403
      // access-to-model denied) blocks just this (credential, model) target,
      // never other models on the same credential. Typed credential codes
      // with no scoped message (invalid_api_key) still ban credential-wide.
      const scope = body === undefined ? undefined : failureScope(body)
      if (status === 401 || scope === "credential" || scope === undefined) {
        const credential = this.credentialKey(key)
        if (credential) this.blockedCredentials.add(credential)
      }
      return false
    }
    // Quota failures keep designed probe patience; other failures cap per target.
    if (failureClass !== "quota" && status !== 429) {
      target.nonQuotaCount += 1
      if (target.nonQuotaCount >= MAX_PER_TARGET) { this.block(key); return false }
    }
    if ((status === 400 || status === 422) && failureClass === "non-retryable") {
      const model = this.modelKey(key)
      this.invalidModels.add(model)
      for (const existing of this.targets.keys()) if (this.modelKey(existing) === model) this.blocked.add(existing)
      return false
    }
    const raw = headers.get("retry-after")?.trim()
    const seconds = raw && /^\d+$/.test(raw) ? Number(raw) : undefined
    const httpDate = raw && seconds === undefined && (
      /^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun), \d{2} (?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) \d{4} \d{2}:\d{2}:\d{2} GMT$/.test(raw)
      || /^(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday), \d{2}-(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)-\d{2} \d{2}:\d{2}:\d{2} GMT$/.test(raw)
      || /^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun) (?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) {1,2}\d{1,2} \d{2}:\d{2}:\d{2} \d{4}$/.test(raw)
    )
    const parsedDate = httpDate ? Date.parse(raw!) : NaN
    const weekday = raw?.match(/^([A-Za-z]+)[, ]/)?.[1]
    const parsedWeekday = Number.isFinite(parsedDate) ? new Date(parsedDate).getUTCDay() : -1
    const date = Number.isFinite(parsedDate) && (weekday === WEEKDAYS[parsedWeekday] || weekday === LONG_WEEKDAYS[parsedWeekday]) ? parsedDate : NaN
    const requestedDelay = seconds !== undefined && !Number.isNaN(seconds)
      ? Math.min(Number.MAX_VALUE - this.now(), seconds * 1_000)
      : Number.isFinite(date) ? Math.max(0, date - this.now()) : 0
    const delay = Number.isFinite(requestedDelay) ? requestedDelay : Number.MAX_VALUE - this.now()
    const backoff = BACKOFF_MS[Math.min(target.count - 1, BACKOFF_MS.length - 1)]! + this.random() * 100
    target.normalAt = this.now() + backoff
    target.hintAt = this.now() + delay
    target.hintDelay = delay
    target.probePending = target.count === 1 && delay > 0
    return true
  }

  async nextRound(signal: AbortSignal) {
    if (signal.aborted) throw signal.reason
    if (this.dispatches >= MAX_DISPATCHES) { this.stopReasonValue = "dispatch_limit"; return false }
    const now = this.now()
    let pollAt: number | undefined
    if (this.concurrencyBlocked && this.concurrencyPolls < CONCURRENCY_POLL_MS.length) {
      pollAt = now + CONCURRENCY_POLL_MS[this.concurrencyPolls]!
    }
    const admissionAt = Math.min(pollAt ?? Infinity, this.rpmWakeAt ?? Infinity)
    const candidates = this.orderedTargets([...this.targets.keys()]).filter(key => (!this.pinned || this.pinned === key) && !this.blocked.has(key) && !this.admissionBlockedTargets.has(key))
    // Ordinary backoff follows the cursor, not whichever independent jitter is smallest.
    const normalKey = candidates.find(key => this.readyAt(this.targets.get(key)!) <= this.targets.get(key)!.normalAt)
    const ordinaryAt = Math.min(candidates.length ? this.targets.get(candidates[0]!)!.normalAt : Infinity, admissionAt)
    const hinted = candidates.map(key => ({ key, at: this.readyAt(this.targets.get(key)!) }))
    const normal = normalKey ? { key: normalKey, at: this.targets.get(normalKey)!.normalAt } : undefined
    const first = hinted.filter(item => item.at > this.targets.get(item.key)!.normalAt).reduce<{ key: string; at: number } | undefined>((best, item) => !best || item.at < best.at ? item : best, normal)
    const proposedAt = Math.min(first?.at ?? Infinity, admissionAt)
    const wakeAt = Math.min(proposedAt, Math.max(now, ordinaryAt) + this.allowance)
    this.concurrencyBlocked = false
    this.admissionBlockedTargets.clear()
    if (!Number.isFinite(wakeAt)) { this.stopReasonValue = "no_retryable_targets"; return false }
    const delay = Math.ceil(Math.max(0, wakeAt - now))
    const extra = Math.max(0, wakeAt - Math.max(now, ordinaryAt))
    if (delay) await this.wait(delay, signal)
    this.allowance -= extra
    this.wakeTarget = first && wakeAt < admissionAt ? first.key : undefined
    if (pollAt !== undefined && pollAt <= this.now()) this.concurrencyPolls++
    if (this.rpmWakeAt !== undefined && this.rpmWakeAt <= this.now()) { this.rpmWakeAt = undefined; this.rpmWakeUsed = true }
    this.round++
    return !signal.aborted
  }
}
