import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { runDirectorCli } from "../bin/director.js";
import { bootstrapDatabase } from "../src/db.js";
import {
  buildCanonCandidate,
  eventPriorityRank,
  makePrefixedId,
  shouldSampleAudit,
  summarizeScorecard,
} from "../src/director-store.js";
import { createApp } from "../src/server.js";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

function makeInMemoryDirectorStore({ approvals = [] } = {}) {
  const events = new Map();
  const eventsByKey = new Map();
  const requests = new Map();
  const requestsByDedupe = new Map();
  const decisions = [];
  const audits = new Map();

  return {
    async ingestEvents(list) {
      let ingested = 0;
      let deduped = 0;
      const eventIds = [];
      for (const ev of list) {
        if (eventsByKey.has(ev.idempotency_key)) {
          deduped += 1;
          continue;
        }
        const row = {
          event_id: ev.event_id || makePrefixedId("evt"),
          idempotency_key: ev.idempotency_key,
          source: ev.source,
          prime: ev.prime,
          domain: ev.domain,
          session_id: ev.session_id || null,
          event_kind: ev.event_kind,
          payload_untrusted: ev.payload_untrusted || {},
          occurred_at: ev.occurred_at || new Date().toISOString(),
          ingested_at: new Date().toISOString(),
          processed_run_id: null,
          acked_at: null,
          acked_by: null,
        };
        events.set(row.event_id, row);
        eventsByKey.set(row.idempotency_key, row.event_id);
        ingested += 1;
        eventIds.push(row.event_id);
      }
      return { ingested, deduped, event_ids: eventIds };
    },

    async listEvents({ prime = null, domain = null, includeAcked = false, limit = 100 } = {}) {
      return [...events.values()]
        .filter(e => (!prime || e.prime === prime) && (!domain || e.domain === domain) && (includeAcked || !e.acked_at))
        .slice(0, limit);
    },

    async ackEvents({ eventIds, ackedBy = "human" }) {
      const ackedIds = [];
      for (const id of eventIds) {
        const ev = events.get(id);
        if (ev && !ev.acked_at) {
          ev.acked_at = new Date().toISOString();
          ev.acked_by = ackedBy;
          ackedIds.push(id);
        }
      }
      return { acked: ackedIds.length, event_ids: ackedIds };
    },

    async createDecisionRequest(input) {
      if (input.dedupe_key && requestsByDedupe.has(input.dedupe_key)) {
        return { created: false, request: requests.get(requestsByDedupe.get(input.dedupe_key)) };
      }
      const requestId = input.request_id || makePrefixedId("req");
      const auditSampled = typeof input.audit_sampled === "boolean"
        ? input.audit_sampled
        : shouldSampleAudit(requestId, input.band);
      const row = {
        request_id: requestId,
        dedupe_key: input.dedupe_key || null,
        prime: input.prime,
        domain: input.domain,
        origin: input.origin,
        run_id: input.run_id || null,
        source_event_ids: input.source_event_ids || [],
        session_ref: input.session_ref || {},
        title: input.title,
        summary: input.summary,
        axes: input.axes || {},
        band: input.band,
        options: input.options || [],
        recommendation: input.recommendation || "",
        proposed_reply: input.proposed_reply || "",
        evidence_refs: input.evidence_refs || [],
        audit_sampled: auditSampled,
        audited_at: null,
        status: input.status || "open",
        created_at: new Date().toISOString(),
        updated_at: new Date().toISOString(),
        resolved_at: null,
      };
      requests.set(requestId, row);
      if (row.dedupe_key) requestsByDedupe.set(row.dedupe_key, requestId);
      return { created: true, request: row };
    },

    async listDecisionRequests({ prime = null, domain = null, status = null, origin = null, auditSampled = null } = {}) {
      return [...requests.values()].filter(r =>
        (!prime || r.prime === prime)
        && (!domain || r.domain === domain)
        && (!status || r.status === status)
        && (!origin || r.origin === origin)
        && (auditSampled === null || r.audit_sampled === auditSampled),
      );
    },

    async getDecisionRequest(requestId) {
      const request = requests.get(requestId);
      if (!request) return null;
      const reqDecs = decisions.filter(d => d.request_id === requestId);
      return {
        request,
        activeDecision: reqDecs.find(d => !d.reversed_at) || null,
        decisions: reqDecs,
        audit: audits.get(requestId) || null,
      };
    },

    async resolveDecisionRequest(requestId, payload) {
      const request = requests.get(requestId);
      if (!request) return { status: "not_found" };
      const existing = decisions.find(d => d.request_id === requestId && !d.reversed_at);
      if (existing) {
        if (existing.actor === payload.actor && existing.choice === payload.choice) {
          return { status: "idempotent", request, decision: existing };
        }
        return { status: "conflict", request, existing };
      }
      const decisionId = makePrefixedId("dec");
      const decision = {
        decision_id: decisionId,
        request_id: requestId,
        supersedes_decision_id: null,
        actor: payload.actor,
        decided_by: payload.decided_by,
        client: payload.client,
        choice: payload.choice,
        rejected: payload.rejected || [],
        rationale: payload.rationale || "",
        reversal_trigger: payload.reversal_trigger || "",
        mem_turn_ids: payload.mem_turn_ids || [],
        attention_seconds: payload.attention_seconds ?? null,
        decided_at: new Date().toISOString(),
        reversed_at: null,
        reversed_by: null,
        reversal_note: null,
        canon_candidate: null,
        canon_synced_at: null,
      };
      if (payload.capture_to_canon) {
        decision.canon_candidate = buildCanonCandidate({ request, decision, kind: "decision" });
      }
      decisions.push(decision);
      request.status = "resolved";
      request.resolved_at = new Date().toISOString();
      for (const eid of request.source_event_ids || []) {
        const ev = events.get(eid);
        if (ev && !ev.acked_at) {
          ev.acked_at = request.resolved_at;
          ev.acked_by = payload.decided_by;
        }
      }
      return { status: "resolved", request, decision };
    },

    async reverseDecisionRequest(requestId, payload) {
      const request = requests.get(requestId);
      if (!request) return { status: "not_found" };
      const prior = decisions.find(d => d.request_id === requestId && !d.reversed_at);
      if (!prior) return { status: "no_active_decision" };
      prior.reversed_at = new Date().toISOString();
      prior.reversed_by = payload.reversed_by;
      prior.reversal_note = payload.note;

      let replacement = null;
      if (payload.new_choice) {
        const decisionId = makePrefixedId("dec");
        replacement = {
          decision_id: decisionId,
          request_id: requestId,
          supersedes_decision_id: prior.decision_id,
          actor: "human",
          decided_by: payload.reversed_by,
          client: payload.client || "cli",
          choice: payload.new_choice,
          rejected: [prior.choice],
          rationale: payload.rationale || payload.note,
          reversal_trigger: payload.reversal_trigger || "",
          mem_turn_ids: payload.mem_turn_ids || prior.mem_turn_ids || [],
          attention_seconds: payload.attention_seconds ?? null,
          decided_at: new Date().toISOString(),
          reversed_at: null,
          reversed_by: null,
          reversal_note: null,
          canon_candidate: null,
          canon_synced_at: null,
        };
        replacement.canon_candidate = buildCanonCandidate({ request, decision: replacement, kind: "reversal" });
        decisions.push(replacement);
        request.status = "resolved";
      } else {
        prior.canon_candidate = buildCanonCandidate({ request, decision: prior, kind: "reversal" });
        request.status = "open";
        request.resolved_at = null;
      }
      return { status: "reversed", reversed: prior, replacement };
    },

    async recordAudit(requestId, payload) {
      const request = requests.get(requestId);
      if (!request) return { status: "not_found" };
      const audit = {
        audit_id: makePrefixedId("aud"),
        request_id: requestId,
        verdict: payload.verdict,
        severity: payload.severity,
        note: payload.note || "",
        audited_by: payload.audited_by,
        audited_at: new Date().toISOString(),
      };
      audits.set(requestId, audit);
      request.audited_at = audit.audited_at;
      return { status: "audited", audit };
    },

    async getInbox({ prime = null, domain = null, includeAllRequests = false } = {}) {
      const filteredApprovals = approvals.filter(a => !prime || a.prime === prime);
      const filteredReqs = [...requests.values()].filter(r => {
        if (prime && r.prime !== prime) return false;
        if (domain && r.domain !== domain) return false;
        if (includeAllRequests) return r.status === "open" || (r.audit_sampled && !r.audited_at);
        return (r.status === "open" && r.band === "escalate") || (r.audit_sampled && !r.audited_at);
      });
      const referenced = new Set();
      for (const r of filteredReqs) {
        if (r.status === "open") {
          for (const eid of r.source_event_ids || []) referenced.add(eid);
        }
      }
      const filteredEvents = [...events.values()].filter(ev =>
        !ev.acked_at
        && (!prime || ev.prime === prime)
        && (!domain || ev.domain === domain)
        && !referenced.has(ev.event_id),
      );
      const items = [
        ...filteredApprovals.map(a => ({
          priority: 1,
          kind: "approval_pending",
          id: `${a.run_id}:${a.step_id}`,
          run_id: a.run_id,
          step_id: a.step_id,
          prime: a.prime,
          domain: a.prime,
          title: `${a.prime}/${a.workflow} approval needed`,
          summary: a.prompt,
          created_at: a.created_at,
        })),
        ...filteredReqs.map(r => ({
          priority: 2,
          kind: r.audit_sampled && !r.audited_at && !(r.status === "open" && r.band === "escalate") ? "audit_sampled" : "decision_request",
          id: r.request_id,
          request_id: r.request_id,
          prime: r.prime,
          domain: r.domain,
          origin: r.origin,
          band: r.band,
          audit_sampled: r.audit_sampled,
          status: r.status,
          title: r.title,
          summary: r.summary,
          created_at: r.created_at,
        })),
        ...filteredEvents.map(ev => ({
          priority: eventPriorityRank(ev.event_kind),
          kind: ev.event_kind,
          id: ev.event_id,
          event_id: ev.event_id,
          source: ev.source,
          prime: ev.prime,
          domain: ev.domain,
          session_id: ev.session_id,
          trust: "untrusted_external",
          payload_untrusted: ev.payload_untrusted,
          created_at: ev.occurred_at,
        })),
      ];
      items.sort((a, b) => a.priority - b.priority || new Date(b.created_at).getTime() - new Date(a.created_at).getTime());
      return {
        items,
        counts: {
          approvals: filteredApprovals.length,
          decision_requests: filteredReqs.length,
          events: filteredEvents.length,
          total: items.length,
        },
      };
    },

    async getScorecard({ prime = null, days = 14 } = {}) {
      const reqList = [...requests.values()].filter(r => !prime || r.prime === prime);
      const reqById = new Map(reqList.map(r => [r.request_id, r]));
      const reqAgg = new Map();
      for (const r of reqList) {
        const key = `${r.origin}|${r.band}`;
        const cur = reqAgg.get(key) || { origin: r.origin, band: r.band, total: 0, sampled: 0 };
        cur.total += 1;
        if (r.audit_sampled) cur.sampled += 1;
        reqAgg.set(key, cur);
      }
      const decAgg = new Map();
      for (const d of decisions) {
        const r = reqById.get(d.request_id);
        if (!r) continue;
        const cur = decAgg.get(r.origin) || { origin: r.origin, decisions: 0, reversed: 0, total_attention_seconds: 0, attn: [] };
        cur.decisions += 1;
        if (d.reversed_at) cur.reversed += 1;
        if (Number.isInteger(d.attention_seconds)) {
          cur.total_attention_seconds += d.attention_seconds;
          cur.attn.push(d.attention_seconds);
        }
        decAgg.set(r.origin, cur);
      }
      const decisionRows = [...decAgg.values()].map(x => {
        x.attn.sort((a, b) => a - b);
        const mid = Math.floor(x.attn.length / 2);
        const median = x.attn.length === 0 ? null : (x.attn.length % 2 ? x.attn[mid] : (x.attn[mid - 1] + x.attn[mid]) / 2);
        return { ...x, median_attention_seconds: median };
      });
      const audAgg = new Map();
      for (const a of audits.values()) {
        const r = reqById.get(a.request_id);
        if (!r) continue;
        const key = `${r.origin}|${a.verdict}|${a.severity}`;
        const cur = audAgg.get(key) || { origin: r.origin, verdict: a.verdict, severity: a.severity, total: 0 };
        cur.total += 1;
        audAgg.set(key, cur);
      }
      return summarizeScorecard({
        prime,
        days,
        requestRows: [...reqAgg.values()],
        decisionRows,
        auditRows: [...audAgg.values()],
      });
    },
  };
}

test("director schema and routes stay strictly opt-in behind PRIME_RUNNER_DIRECTOR", async () => {
  const queriesOff = [];
  const poolOff = {
    async query(sql) {
      queriesOff.push(sql);
      return { rows: [{ schema_name: "absurd" }] };
    },
  };
  await bootstrapDatabase(poolOff, { queueName: "primes", directorEnabled: false, log: () => {} });
  assert.equal(queriesOff.some(q => q.includes("director_events")), false);

  const queriesOn = [];
  const poolOn = {
    async query(sql) {
      queriesOn.push(sql);
      return { rows: [{ schema_name: "absurd" }] };
    },
  };
  await bootstrapDatabase(poolOn, { queueName: "primes", directorEnabled: true, log: () => {} });
  assert.equal(queriesOn.some(q => q.includes("director_decisions_active_req_idx")), true);

  const directorSql = readFileSync(path.join(REPO_ROOT, "sql", "director.sql"), "utf8");
  assert.match(directorSql, /WHERE reversed_at IS NULL/);
  assert.match(directorSql, /audited_at TIMESTAMPTZ/);
  assert.match(directorSql, /canon_candidate JSONB/);

  const primes = { all: () => ({}), get: () => null, error: () => null };
  const { app: disabledApp } = createApp({ primes, absurd: {}, store: {}, workspaced: {}, directorEnabled: false });
  assert.equal((await disabledApp.request("/v1/inbox")).status, 404);
  assert.equal((await disabledApp.request("/v1/events/ingest", { method: "POST", body: "{}" })).status, 404);
  assert.equal((await disabledApp.request("/v1/evals/scorecard")).status, 404);
});

test("shouldSampleAudit is deterministic and never samples escalate band", () => {
  assert.equal(shouldSampleAudit("req_fixed_1", "escalate", 1.0), false);
  const first = shouldSampleAudit("req_fixed_1", "auto_handle", 0.2);
  const second = shouldSampleAudit("req_fixed_1", "auto_handle", 0.2);
  assert.equal(first, second);

  let sampled = 0;
  for (let i = 0; i < 500; i += 1) {
    if (shouldSampleAudit(`req_sample_${i}`, "auto_handle", 0.2)) sampled += 1;
  }
  assert.ok(sampled > 60 && sampled < 140, `expected ~100/500 sampled, got ${sampled}`);
});

test("director routes enforce auth, payload bounds, idempotent resolve, reversal supersession, audit clearing, and inbox ordering", async () => {
  const directorStore = makeInMemoryDirectorStore({
    approvals: [{
      run_id: "run_1",
      step_id: "approve_deploy",
      prime: "labrat",
      workflow: "fix-service",
      prompt: "Restart qbit?",
      created_at: "2026-12-28T08:00:00Z",
    }],
  });
  const primes = { all: () => ({}), get: () => null, error: () => null };
  const { app } = createApp({
    primes,
    absurd: {},
    store: {},
    workspaced: {},
    token: "secret-dir-tok",
    directorEnabled: true,
    directorStore,
  });

  const authHeaders = { authorization: "Bearer secret-dir-tok", "content-type": "application/json" };
  assert.equal((await app.request("/v1/inbox")).status, 401);

  const oversize = await app.request("/v1/events/ingest", {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({
      events: [{
        idempotency_key: "big-1",
        source: "pi-sync",
        prime: "swarm-director",
        domain: "mem",
        event_kind: "pending_question",
        payload_untrusted: { blob: "x".repeat(70 * 1024) },
      }],
    }),
  });
  assert.equal(oversize.status, 400);

  const tooMany = await app.request("/v1/events/ingest", {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({
      events: Array.from({ length: 101 }, (_, i) => ({
        idempotency_key: `k-${i}`,
        source: "manual",
        prime: "swarm-director",
        domain: "mem",
        event_kind: "mem_needs_you",
        payload_untrusted: {},
      })),
    }),
  });
  assert.equal(tooMany.status, 400);

  const ingest1 = await app.request("/v1/events/ingest", {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({
      events: [
        {
          idempotency_key: "mem:m1",
          source: "mem",
          prime: "swarm-director",
          domain: "mem",
          session_id: "sess-1",
          event_kind: "mem_needs_you",
          occurred_at: "2026-12-28T09:00:00Z",
          payload_untrusted: { goal: "Review triage PR" },
        },
        {
          idempotency_key: "sync:s1",
          source: "pi-sync",
          prime: "swarm-director",
          domain: "pi-web",
          session_id: "sess-2",
          event_kind: "pending_question",
          occurred_at: "2026-12-28T09:05:00Z",
          payload_untrusted: { question: "Merge #120?" },
        },
      ],
    }),
  });
  assert.equal(ingest1.status, 201);
  const ingestedBody = await ingest1.json();
  assert.equal(ingestedBody.ingested, 2);
  const [memEventId, syncEventId] = ingestedBody.event_ids;

  const evList = await (await app.request("/v1/events", { headers: authHeaders })).json();
  assert.equal(evList.trust, "untrusted_external");
  assert.equal(evList.events[0].trust, "untrusted_external");

  const escReq = await (await app.request("/v1/decisions/requests", {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({
      dedupe_key: "req-dedupe-1",
      prime: "swarm-director",
      domain: "pi-web",
      origin: "director_shadow",
      source_event_ids: [syncEventId],
      title: "Merge pi-web#120?",
      summary: "CI green, touches /deploy/",
      band: "escalate",
      recommendation: "merge",
    }),
  })).json();
  assert.equal(escReq.created, true);
  assert.equal(escReq.request.audit_sampled, false);

  const auditReq = await (await app.request("/v1/decisions/requests", {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({
      prime: "swarm-director",
      domain: "mem",
      origin: "director_shadow",
      title: "Auto-handled formatting question",
      summary: "Proposed keeping existing flag style",
      band: "auto_handle",
      audit_sampled: true,
      proposed_reply: "Keep flag style.",
    }),
  })).json();

  const inbox1 = await (await app.request("/v1/inbox", { headers: authHeaders })).json();
  assert.deepEqual(inbox1.items.map(i => i.priority), [1, 2, 2, 5]);
  assert.equal(inbox1.items.some(i => i.id === syncEventId), false);
  assert.equal(inbox1.items.some(i => i.id === memEventId), true);

  const res1 = await app.request(`/v1/decisions/requests/${escReq.request.request_id}/resolve`, {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({
      choice: "merge",
      rationale: "CI green and diff clean",
      attention_seconds: 30,
      capture_to_canon: true,
    }),
  });
  assert.equal(res1.status, 200);
  const res1Body = await res1.json();
  assert.equal(res1Body.decision.canon_candidate.type, "decision");

  const retrySame = await app.request(`/v1/decisions/requests/${escReq.request.request_id}/resolve`, {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({ choice: "merge" }),
  });
  assert.equal(retrySame.status, 200);
  assert.equal((await retrySame.json()).idempotent, true);

  const conflict = await app.request(`/v1/decisions/requests/${escReq.request.request_id}/resolve`, {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({ choice: "hold" }),
  });
  assert.equal(conflict.status, 409);

  const rev = await app.request(`/v1/decisions/requests/${escReq.request.request_id}/reverse`, {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({ note: "Hold for deploy window", new_choice: "hold", attention_seconds: 20 }),
  });
  assert.equal(rev.status, 200);
  const revBody = await rev.json();
  assert.equal(revBody.replacement.supersedes_decision_id, res1Body.decision.decision_id);
  assert.equal(revBody.replacement.canon_candidate.type, "reversal");

  const aud = await app.request(`/v1/decisions/requests/${auditReq.request.request_id}/audit`, {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({ verdict: "should_have_escalated", severity: "high", note: "Missed taste call" }),
  });
  assert.equal(aud.status, 200);

  const ack = await app.request("/v1/events/ack", {
    method: "POST",
    headers: authHeaders,
    body: JSON.stringify({ eventIds: [memEventId], ackedBy: "bryan:cli" }),
  });
  assert.equal((await ack.json()).acked, 1);

  const inboxAfter = await (await app.request("/v1/inbox", { headers: authHeaders })).json();
  assert.equal(inboxAfter.items.length, 1);
  assert.equal(inboxAfter.items[0].kind, "approval_pending");

  const sc = await (await app.request("/v1/evals/scorecard?prime=swarm-director&days=14", { headers: authHeaders })).json();
  assert.equal(sc.by_origin.director_shadow.requests_total, 2);
  assert.equal(sc.by_origin.director_shadow.decisions_total, 2);
  assert.equal(sc.by_origin.director_shadow.reversed_decisions, 1);
  assert.equal(sc.by_origin.director_shadow.high_severity_silent_errors, 1);
  assert.equal(sc.by_origin.director_shadow.total_attention_seconds, 50);
});

test("bin/director.js CLI talks to prime-runner API, ingests mem NEEDS_YOU, and prints drop command safely", async () => {
  const directorStore = makeInMemoryDirectorStore();
  const primes = { all: () => ({}), get: () => null, error: () => null };
  const { app } = createApp({
    primes,
    absurd: {},
    store: {},
    workspaced: {},
    token: "cli-tok",
    directorEnabled: true,
    directorStore,
  });

  const fetchImpl = async (url, init) => {
    const parsed = new URL(url);
    return app.request(`${parsed.pathname}${parsed.search}`, init);
  };
  const runCli = async (argv, extra = {}) => {
    let out = "";
    const code = await runDirectorCli(argv, {
      env: { PRIME_RUNNER_URL: "http://runner.local", PRIME_RUNNER_TOKEN: "cli-tok", PI_WEB_PUBLIC_URL: "https://pi.bry-guy.net" },
      fetchImpl,
      stdout: { write(chunk) { out += chunk; } },
      ...extra,
    });
    return { code, out };
  };

  const ingestRes = await runCli(["ingest", "--from-mem", "--prime", "swarm-director", "--json"], {
    execCommand: async () => ({
      stdout: JSON.stringify({
        recent_sessions: [
          { session_id: "sess-needs-1", repo: "mem", status: "NEEDS_YOU", goal: "Merge replay triage", updated_at: "2026-12-28T10:00:00Z" },
          { session_id: "sess-done-2", repo: "mem", status: "DONE", goal: "Already done", updated_at: "2026-12-28T09:00:00Z" },
        ],
      }),
    }),
  });
  assert.equal(ingestRes.code, 0);
  const ingested = JSON.parse(ingestRes.out);
  assert.equal(ingested.ingested, 1);

  const inboxRes = await runCli(["inbox", "--prime", "swarm-director"]);
  assert.equal(inboxRes.code, 0);
  assert.match(inboxRes.out, /mem_needs_you/);

  const ackRes = await runCli(["ack", ingested.event_ids[0]]);
  assert.equal(ackRes.code, 0);
  assert.match(ackRes.out, /Acked 1 event/);

  let spawned = false;
  const dropRes = await runCli(["drop", "sess-needs-1"], {
    spawnInteractive: () => { spawned = true; return { status: 0 }; },
  });
  assert.equal(dropRes.code, 0);
  assert.equal(spawned, false);
  assert.match(dropRes.out, /pi --session sess-needs-1/);
  assert.match(dropRes.out, /https:\/\/pi\.bry-guy\.net\/\?session=sess-needs-1/);
});
