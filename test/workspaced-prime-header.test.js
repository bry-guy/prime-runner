import test from "node:test";
import assert from "node:assert/strict";
import { createWorkspacedClient } from "../src/workspaced.js";
import { drainWorkerFollowUps } from "../src/follow-ups.js";

test("prime-runner sends x-pi-prime on every workspaced call made for a prime", async () => {
  const seen = [];
  const fetchImpl = async (url, init = {}) => {
    const u = String(url).replace("http://ws", "");
    const method = init.method || "GET";
    seen.push({ method, u, prime: init.headers?.["x-pi-prime"] ?? null });
    if (method === "GET" && u === "/v1/workspaces") {
      return Response.json({ workspaces: [
        { name: "labrat", repository: "project:labrat", grant: "labrat", provider: "openshell", state: "running" },
        { name: "labrat-infra-proposer", repository: "project:labrat-infra-proposer", grant: "infra-proposer", provider: "openshell", state: "running" },
      ] });
    }
    if (method === "GET" && u === "/v1/grants") {
      return Response.json({ grants: [
        { name: "infra-proposer", role: "infra/infra-proposer", provider: "openshell", repos: ["project:labrat-infra-proposer"] },
      ] });
    }
    if (method === "POST" && u.endsWith("/wake")) return Response.json({ ok: true });
    if (method === "GET" && u.endsWith("/api/health")) return Response.json({ ok: true });
    if (method === "GET" && u.endsWith("/api/state")) return Response.json({ projects: [] });
    if (method === "POST" && u.includes("/sessions")) return Response.json({ id: "sess_1" });
    if (method === "GET" && u.endsWith("/transcript")) return Response.json({ streaming: false, records: [{ role: "assistant", text: "Done" }] });
    if (method === "POST" && u.endsWith("/note")) return Response.json({ ok: true });
    if (method === "POST" && u.endsWith("/consolidate")) return Response.json({ result: { consolidated: 1 } });
    if (method === "GET" && u.includes("/api/memory")) return Response.json({ configured: true });
    if (method === "GET" && u.endsWith("/api/follow-ups")) return Response.json({ requests: [] });
    if (method === "POST" && u.endsWith("/follow-ups/ack")) return Response.json({ ok: true });
    return new Response("{}", { status: 200 });
  };
  const ws = createWorkspacedClient({ baseUrl: "http://ws", token: "token", fetchImpl, turnPollMs: 5 });

  await ws.runAgentTurn({ project: "labrat", grant: "labrat", agent: "labrat", prompt: "hi" });
  await ws.runRoleTurn({ prime: "labrat", role: "infra/infra-proposer", prompt: "check" });
  await ws.postConversationNote({ project: "labrat", grant: "labrat", agent: "labrat", existingSessionId: "sess_1", text: "report" });
  await ws.consolidateMemory("labrat");
  await ws.getMemory("labrat");
  await ws.getMemoryTopic("labrat", "storage");
  await drainWorkerFollowUps({
    prime: { name: "labrat" },
    workspace: "labrat",
    workspaced: ws,
    store: { listRuns: async () => [] },
    spawnWorkflow: async () => ({}),
    cancelRun: async () => {},
  });

  assert.ok(seen.length >= 20);
  assert.deepEqual([...new Set(seen.map(s => s.prime))], ["labrat"]);
  assert.ok(seen.some(s => s.u === "/v1/grants" && s.method === "GET"));
  assert.ok(seen.some(s => s.u.endsWith("/api/follow-ups/ack") && s.method === "POST"));
  assert.ok(seen.some(s => s.u.endsWith("/consolidate") && s.method === "POST"));
});
