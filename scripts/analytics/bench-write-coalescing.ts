#!/usr/bin/env bun
/**
 * Fixture bench: per-request SQLite transactions (synchronous=FULL, one
 * fsync each — the old recordUsageEvent shape) vs group-commit micro-batch
 * (one transaction per 64 events). Also measures exporter interference:
 * write p99 while a batched usage_buckets export scan runs concurrently.
 * Fixture only — not the full gateway path.
 */
import { Database } from "bun:sqlite"
import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { exportUsageBuckets } from "./export-usage"

const dir = mkdtempSync(join(tmpdir(), "rawroute-bench-"))
const N = Number(process.env.BENCH_N || 2000)
const BATCH = 64

function freshDb(name: string) {
  const db = new Database(join(dir, name), { create: true })
  db.run("PRAGMA journal_mode = WAL")
  db.run("PRAGMA synchronous = FULL")
  db.run("CREATE TABLE rawroute_documents (path TEXT PRIMARY KEY, collection_path TEXT, document_id TEXT, data TEXT, updated_at TEXT)")
  db.run("CREATE TABLE usage_buckets (workspaceId TEXT, granularity TEXT, bucketStart TEXT, bucketEnd TEXT, gatewayKeyId TEXT, gatewayModelId TEXT, provenance TEXT, requests INTEGER, costMicros INTEGER)")
  return db
}

function percentile(sorted: number[], p: number) {
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))]!
}

function report(label: string, latenciesMs: number[], wallMs: number) {
  const sorted = [...latenciesMs].sort((a, b) => a - b)
  console.log(JSON.stringify({
    label, n: latenciesMs.length,
    p50Ms: +percentile(sorted, 50).toFixed(3),
    p99Ms: +percentile(sorted, 99).toFixed(3),
    wallMs: +wallMs.toFixed(1),
    writesPerSec: Math.round((latenciesMs.length / wallMs) * 1000),
  }))
}

const payload = JSON.stringify({ id: "evt", gatewayKeyId: "key1", gatewayModelId: "model/a", costMicros: 123, inputTokens: 100, outputTokens: 50 })

// Before: one BEGIN IMMEDIATE/COMMIT (fsync) per event.
{
  const db = freshDb("before.sqlite")
  const insert = db.query("INSERT INTO rawroute_documents VALUES (?,?,?,?,CURRENT_TIMESTAMP)")
  const latencies: number[] = []
  const start = performance.now()
  for (let i = 0; i < N; i++) {
    const t = performance.now()
    db.run("BEGIN IMMEDIATE")
    insert.run(`ws/usageEvents/evt-${i}`, "ws/usageEvents", `evt-${i}`, payload)
    db.run("COMMIT")
    latencies.push(performance.now() - t)
  }
  report("per-request-tx", latencies, performance.now() - start)
  db.close()
}

// After: group-commit, one transaction per batch of 64.
{
  const db = freshDb("after.sqlite")
  const insert = db.query("INSERT INTO rawroute_documents VALUES (?,?,?,?,CURRENT_TIMESTAMP)")
  const latencies: number[] = []
  const start = performance.now()
  for (let base = 0; base < N; base += BATCH) {
    const t = performance.now()
    db.run("BEGIN IMMEDIATE")
    for (let i = base; i < Math.min(N, base + BATCH); i++) {
      insert.run(`ws/usageEvents/evt-${i}`, "ws/usageEvents", `evt-${i}`, payload)
    }
    db.run("COMMIT")
    const perWrite = (performance.now() - t) / Math.min(BATCH, N - base)
    for (let i = base; i < Math.min(N, base + BATCH); i++) latencies.push(perWrite)
  }
  report("group-commit-64", latencies, performance.now() - start)
  db.close()
}

// Exporter interference: seed buckets, export while timing group-commits.
{
  const db = freshDb("export.sqlite")
  const bucket = db.query("INSERT INTO usage_buckets VALUES (?,?,?,?,?,?,?,?,?)")
  db.run("BEGIN")
  for (let d = 0; d < 30; d++) for (let h = 0; h < 24; h++) {
    const day = String(d + 1).padStart(2, "0"), hour = String(h).padStart(2, "0")
    bucket.run("ws1", "hourly", `2026-11-${day}T${hour}:00:00.000Z`, `2026-11-${day}T${hour}:59:00.000Z`, "key1", "model/a", "runtime", 10, 500)
  }
  db.run("COMMIT")
  const insert = db.query("INSERT INTO rawroute_documents VALUES (?,?,?,?,CURRENT_TIMESTAMP)")
  const writeBatch = (base: number) => {
    const t = performance.now()
    db.run("BEGIN IMMEDIATE")
    for (let i = 0; i < BATCH; i++) insert.run(`ws/usageEvents/x-${base + i}`, "ws/usageEvents", `x-${base + i}`, payload)
    db.run("COMMIT")
    return performance.now() - t
  }
  const idle: number[] = [], during: number[] = []
  for (let i = 0; i < 30; i++) idle.push(writeBatch(i * BATCH))
  const exportStart = performance.now()
  const result = exportUsageBuckets(join(dir, "export.sqlite"), join(dir, "out"))
  const exportMs = performance.now() - exportStart
  for (let i = 30; i < 60; i++) during.push(writeBatch(i * BATCH))
  report("group-commit-batch-idle", idle, idle.reduce((a, b) => a + b, 0))
  report("group-commit-batch-after-export", during, during.reduce((a, b) => a + b, 0))
  console.log(JSON.stringify({ label: "exporter", rows: result.rows, partitions: result.partitions.length, exportMs: +exportMs.toFixed(1) }))
  db.close()
}
