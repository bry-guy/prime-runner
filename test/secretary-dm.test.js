import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { acquireLock, askContext, gateDecision, parseDecisions, parseDeployMergeOk, prBlockers, quotaResetAt, resolvePr } from "../src/secretary-dm.js";

const NOW = Date.parse("2026-12-29T09:00:00Z");
const ASK = "Say the word and I'll merge PR #12.";
const TEXT = `Done: https://github.com/bry-guy/ghossh/pull/12 is green.\nSeparately, approve 1Password when you're at the Mac.\n\n${ASK}`;
const candidate = { sessionId: "s1", peer: "mac/pi:x", category: "session_idle" };
const live = (over = {}) => ({ busy: false, lastRole: "assistant", lastText: TEXT, turnId: "t1", lastUserTs: "2026-12-29T08:00:00Z", ...over });
const goodPr = (over = {}) => ({
  url: "https://github.com/bry-guy/ghossh/pull/12", state: "OPEN", isDraft: false, author: { login: "bry-guy" }, baseRefName: "main",
  headRefOid: "abcdef1234567890", mergeable: "MERGEABLE", mergeStateStatus: "CLEAN", changedFiles: 1, files: [{ path: "src/a.go" }],
  statusCheckRollup: [{ conclusion: "SUCCESS" }, { conclusion: "SKIPPED" }], ...over,
});
const merge = { sessionId: "s1", action: "reply", kind: "merge_pr", confidence: "high", quote: ASK };
const gate = (over = {}) => gateDecision({ decision: merge, candidate, live: live(), state: { autoDms: {} }, nowMs: NOW, getPr: async () => goodPr(), ...over });

test("merge DM is templated, pinned to the checked head, and discloses it is automated", async () => {
  const out = await gate();
  assert.equal(out.send, true);
  assert.match(out.text, /squash-merge https:\/\/github.com\/bry-guy\/ghossh\/pull\/12 at head abcdef1234/);
  assert.match(out.text, /he did not type it/);
});

test("merge is blocked by each unsafe PR property", () => {
  const b = (over, repo = "bry-guy/ghossh", deployOk) => prBlockers(goodPr(over), { repo, deployOk });
  assert.deepEqual(b({}), []);
  assert.deepEqual(b({ statusCheckRollup: [] }), ["ci_not_green"]);
  assert.deepEqual(b({ statusCheckRollup: [{ conclusion: "SUCCESS" }, { status: "IN_PROGRESS", conclusion: "" }] }), ["ci_not_green"]);
  assert.deepEqual(b({ files: [{ path: "deploy/k8s/a.yaml" }] }), ["protected_files"]);
  assert.deepEqual(b({ files: [{ path: "server/auth-flow.js" }] }), ["protected_files"]);
  assert.deepEqual(b({ changedFiles: 150 }), ["files_unverified"]);
  assert.deepEqual(b({ author: { login: "someone" } }), ["not_bryans_pr"]);
  assert.deepEqual(b({ mergeStateStatus: "DIRTY" }), ["pr_not_clean"]);
  assert.deepEqual(b({}, "bry-guy/pi-web"), ["deploys_on_merge"]);
  assert.deepEqual(b({}, "bry-guy/pi-web", new Set(["bry-guy/pi-web"])), []);
  const def = parseDeployMergeOk(undefined);
  for (const ok of ["bry-guy/pi-web", "bry-guy/pi-sync", "bry-guy/prime-runner"]) assert.deepEqual(b({}, ok, def), []);
  for (const blocked of ["bry-guy/infra", "bry-guy/switchboard", "bry-guy/library"]) assert.deepEqual(b({}, blocked, def), ["deploys_on_merge"]);
  assert.deepEqual(b({}, "bry-guy/pi-web", parseDeployMergeOk("")), ["deploys_on_merge"]);
});

test("nothing sends when the session moved on, is busy, or the ask was invented", async () => {
  assert.deepEqual((await gate({ live: live({ busy: true }) })).reasons, ["session_moved_on"]);
  assert.deepEqual((await gate({ live: live({ lastRole: "user" }) })).reasons, ["session_moved_on"]);
  assert.deepEqual((await gate({ live: live({ lastText: "Merged. All done here." }) })).reasons, ["ask_not_in_live_message"]);
  assert.deepEqual((await gate({ candidate: undefined })).reasons, ["unknown_session"]);
  assert.deepEqual((await gate({ decision: { ...merge, confidence: "medium" } })).reasons, ["not_high_confidence"]);
  assert.deepEqual((await gate({ candidate: { ...candidate, category: "session_waiting" } })).reasons, ["open_dialog"]);
});

test("per-turn, per-session and daily caps hold", async () => {
  const sent = [NOW - 1000];
  assert.deepEqual((await gate({ state: { autoDms: { s1: { turnIds: ["t1"], sent } } } })).reasons, ["already_dm_for_turn"]);
  assert.deepEqual((await gate({ state: { autoDms: { s1: { turnIds: ["a", "b"], sent: [NOW - 2, NOW - 1] } } } })).reasons, ["session_dm_cap_reached"]);
  assert.deepEqual((await gate({ state: { autoDms: { other: { turnIds: [], sent } } }, maxDailyDms: 1 })).reasons, ["daily_dm_cap_reached"]);
});

test("free-text replies judge the requested action, not unrelated text elsewhere", async () => {
  const text = "The 1Password step still waits for you.\n\nI added the parser.\nShould I add tests for the empty case too?";
  const decision = { sessionId: "s1", action: "reply", kind: "proceed", confidence: "high", quote: "Should I add tests for the empty case too?", reply: "Yes, add them." };
  assert.equal((await gate({ decision, live: live({ lastText: text }) })).send, true);
  assert.equal((await gate({ decision: { ...decision, reply: "Yes, and delete the old volume." }, live: live({ lastText: text }) })).send, false);
  const risky = "Next step:\nShould I rotate the login token now?";
  assert.ok((await gate({ decision: { ...decision, quote: "Should I rotate the login token now?" }, live: live({ lastText: risky }) })).reasons.includes("credentials_or_secrets"));
  const m = await gate({ decision: { ...decision, quote: ASK, reply: "Yes" } });
  assert.ok(m.reasons.includes("merge_needs_pr_check"));
});

test("PR resolution refuses ambiguity", () => {
  assert.deepEqual(resolvePr(ASK, TEXT), { repo: "bry-guy/ghossh", number: 12 });
  assert.equal(resolvePr("merge #12 and #13?", TEXT), null);
  assert.equal(resolvePr("merge #12?", `${TEXT} also bry-guy/mem#12`), null);
  assert.equal(resolvePr("merge it?", TEXT), null);
});

test("askContext spans lines and rejects short quotes", () => {
  assert.equal(askContext("a\nfirst part\nsecond part", "first part second part"), "a\nfirst part\nsecond part");
  assert.equal(askContext("yes please", "yes"), null);
});

test("quota notices parse their reset; ordinary prose does not", () => {
  assert.equal(quotaResetAt("Individual quota reached. Resets in 1h3m1s.", NOW), NOW + 3_781_000);
  assert.equal(quotaResetAt("Should I raise the quota?", NOW), null);
  assert.equal(quotaResetAt(`${"x".repeat(400)} quota. Resets in 1h`, NOW), null);
});

test("decisions come from the last JSON fence and malformed output throws", () => {
  assert.equal(parseDecisions('report\n```json\n{"decisions":[{"action":"skip"}]}\n```').length, 1);
  assert.throws(() => parseDecisions("WOULD REPLY: yes"));
  assert.throws(() => parseDecisions('```json\n{"decisions":"x"}\n```'));
});

test("lock is exclusive until released", () => {
  const p = path.join(mkdtempSync(path.join(os.tmpdir(), "sec-")), "lock");
  const release = acquireLock(p);
  assert.equal(acquireLock(p), null);
  release();
  assert.ok(acquireLock(p));
});
