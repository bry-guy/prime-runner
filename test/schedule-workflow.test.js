import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { createPrimesStore } from "../src/primes.js";
import { createScheduler } from "../src/scheduler.js";
import { executeWorkflow } from "../src/workflow.js";

test("primes store validates schedule_workflow and workflow scope exposes prime.brief", async (t) => {
  const dir = mkdtempSync(path.join(tmpdir(), "prime-sched-wf-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  mkdirSync(path.join(dir, "labrat", "workflows"), { recursive: true });
  writeFileSync(
    path.join(dir, "labrat", "prime.yaml"),
    [
      "name: labrat",
      'schedule: "0 8 * * *"',
      "schedule_workflow: health-and-remediate",
      "roles:",
      "  - infra/infra-proposer",
    ].join("\n"),
  );
  writeFileSync(path.join(dir, "labrat", "brief.md"), "Run homelab check and remediate.");
  writeFileSync(
    path.join(dir, "labrat", "workflows", "health-and-remediate.yaml"),
    [
      "name: health-and-remediate",
      "steps:",
      "  - id: check",
      "    type: agent",
      '    prompt: "{{ prime.brief }}"',
      "  - id: propose",
      "    type: role",
      "    role: infra/infra-proposer",
      '    when: \'steps.check.reply contains "PROPOSE_PR:"\'',
      '    prompt: "Open PR from: {{ steps.check.reply }}"',
    ].join("\n"),
  );

  const primes = createPrimesStore(dir);
  const labrat = primes.get("labrat");
  assert.equal(labrat.scheduleWorkflow, "health-and-remediate");

  const prompts = [];
  const roleCalls = [];
  const ctx = { step: async (_id, fn) => fn() };
  const workspaced = {
    runAgentTurn: async ({ prompt }) => {
      prompts.push(prompt);
      return { ok: true, reply: "WARN\nPROPOSE_PR: mask serial-getty" };
    },
    runRoleTurn: async (args) => {
      roleCalls.push(args);
      return { ok: true, reply: "opened PR #999" };
    },
  };

  const out = await executeWorkflow(
    { runId: "run-1", prime: "labrat", workflow: labrat.scheduleWorkflow },
    ctx,
    { primes, workspaced },
  );
  assert.equal(out.steps.check.ok, true);
  assert.deepEqual(prompts, ["Run homelab check and remediate."]);
  assert.equal(roleCalls.length, 1);
  assert.equal(roleCalls[0].role, "infra/infra-proposer");
  assert.match(roleCalls[0].prompt, /PROPOSE_PR: mask serial-getty/);
});

test("primes store rejects unknown schedule_workflow and scheduler resyncs on workflow change", (t) => {
  const dir = mkdtempSync(path.join(tmpdir(), "prime-sched-bad-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  mkdirSync(path.join(dir, "bad"), { recursive: true });
  writeFileSync(
    path.join(dir, "bad", "prime.yaml"),
    ['name: bad', 'schedule: "0 8 * * *"', "schedule_workflow: missing-wf"].join("\n"),
  );
  const badStore = createPrimesStore(dir);
  assert.equal(badStore.get("bad"), null);
  assert.match(badStore.error(), /missing-wf/);

  const logs = [];
  let currentWorkflow = "wf-a";
  const fakePrimes = {
    all: () => ({
      labrat: {
        name: "labrat",
        schedule: "0 8 * * *",
        timeZone: "UTC",
        scheduleWorkflow: currentWorkflow,
      },
    }),
  };
  const scheduler = createScheduler({
    primes: fakePrimes,
    enabled: true,
    triggerBrief: async () => {},
    log: (msg) => logs.push(msg),
  });
  t.after(() => scheduler.stop());

  scheduler.sync();
  assert.ok(logs.some((l) => l.includes("-> wf-a")));
  currentWorkflow = "wf-b";
  scheduler.sync();
  assert.ok(logs.some((l) => l.includes("-> wf-b")));
});
