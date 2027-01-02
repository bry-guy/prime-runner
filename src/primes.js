// Loads data-only prime definitions from PRIMES_DIR with mtime reload.
// Supports both nested folders:
//   <dir>/<prime>/prime.yaml, brief.md, workflows/<wf>.yaml
// and flat Kubernetes ConfigMap mounts using "__" path separators:
//   <dir>/<prime>__prime.yaml, <prime>__brief.md, <prime>__workflows__<wf>.yaml
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import YAML from "yaml";
import { assertSafeShellTemplate } from "./template.js";

const NAME_RE = /^[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?$/;
const STEP_ID_RE = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$/;
const ROLE_RE = /^[a-z0-9][a-z0-9._-]*\/[a-z0-9][a-z0-9._-]*$/;
export const STEP_TYPES = new Set(["run", "agent", "role", "ask", "sleep", "wait", "consolidate"]);

function walkStats(dir, prefix = "", out = []) {
  let entries;
  try { entries = readdirSync(dir, { withFileTypes: true }); } catch { return out; }
  entries.sort((a, b) => a.name.localeCompare(b.name));
  for (const entry of entries) {
    if (entry.name.startsWith(".")) continue;
    const full = path.join(dir, entry.name);
    const rel = prefix ? `${prefix}/${entry.name}` : entry.name;
    let st;
    try { st = statSync(full); } catch { continue; }
    if (st.isDirectory()) walkStats(full, rel, out);
    else if (st.isFile()) out.push(`${rel}:${st.ino}:${st.mtimeMs}:${st.size}`);
  }
  return out;
}

export function parseWorkflowSpec(raw, fallbackName) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) throw new Error(`${fallbackName}: workflow must be a YAML mapping`);
  const name = typeof raw.name === "string" && raw.name.trim() ? raw.name.trim() : fallbackName;
  if (!NAME_RE.test(name)) throw new Error(`invalid workflow name ${name}`);
  if (!Array.isArray(raw.steps) || raw.steps.length === 0) throw new Error(`${name}: steps must be a non-empty list`);
  const seenIds = new Set();
  const steps = raw.steps.map((step, i) => {
    if (!step || typeof step !== "object" || Array.isArray(step)) throw new Error(`${name}.steps[${i}] must be a mapping`);
    if (typeof step.id !== "string" || !STEP_ID_RE.test(step.id)) throw new Error(`${name}.steps[${i}].id must be an identifier`);
    if (seenIds.has(step.id)) throw new Error(`${name}: duplicate step id ${step.id}`);
    seenIds.add(step.id);
    if (!STEP_TYPES.has(step.type)) throw new Error(`${name}.${step.id}: unknown step type ${step.type}`);
    if (step.type === "role" && (typeof step.role !== "string" || !ROLE_RE.test(step.role))) {
      throw new Error(`${name}.${step.id}: role step requires role <repo>/<role>`);
    }
    if (step.type === "agent" && typeof step.prompt !== "string") throw new Error(`${name}.${step.id}: agent step requires prompt`);
    if (step.type === "run" && typeof step.command !== "string") throw new Error(`${name}.${step.id}: run step requires command`);
    if (step.type === "run") assertSafeShellTemplate(step.command);
    if (step.type === "wait" && typeof step.command === "string") assertSafeShellTemplate(step.command);
    if (step.type === "ask" && typeof step.prompt !== "string") throw new Error(`${name}.${step.id}: ask step requires prompt`);
    return { ...step };
  });
  return {
    name,
    description: typeof raw.description === "string" ? raw.description : "",
    dedupe: typeof raw.dedupe === "string" && raw.dedupe.trim() ? raw.dedupe.trim() : null,
    steps,
  };
}

function buildPrime(folderName, { primeYamlText, briefText = "", workflowFiles = [] }) {
  const raw = YAML.parse(primeYamlText);
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) throw new Error(`${folderName}/prime.yaml must be a YAML mapping`);
  const name = typeof raw.name === "string" && raw.name.trim() ? raw.name.trim() : folderName;
  if (!NAME_RE.test(name)) throw new Error(`invalid prime name ${name}`);
  const roles = Array.isArray(raw.roles) ? raw.roles : [];
  if (!roles.every(r => typeof r === "string" && ROLE_RE.test(r))) throw new Error(`${name}.roles must be <repo>/<role> strings`);
  const workflows = {};
  for (const { file, text } of workflowFiles) {
    const parsed = parseWorkflowSpec(YAML.parse(text), file.replace(/\.(?:ya?ml)$/i, ""));
    workflows[parsed.name] = parsed;
  }
  const scheduleWorkflow = typeof raw.schedule_workflow === "string" && raw.schedule_workflow.trim()
    ? raw.schedule_workflow.trim()
    : typeof raw.scheduleWorkflow === "string" && raw.scheduleWorkflow.trim()
      ? raw.scheduleWorkflow.trim()
      : null;
  if (scheduleWorkflow && !workflows[scheduleWorkflow]) {
    throw new Error(`${name}: schedule_workflow "${scheduleWorkflow}" not found in workflows`);
  }
  return {
    name,
    displayName: typeof raw.displayName === "string" && raw.displayName.trim() ? raw.displayName.trim() : null,
    avatarUrl: typeof raw.avatarUrl === "string" && raw.avatarUrl.trim() ? raw.avatarUrl.trim() : null,
    description: typeof raw.description === "string" ? raw.description : "",
    model: typeof raw.model === "string" && raw.model.trim() ? raw.model.trim() : null,
    consolidateModel: typeof raw.consolidate_model === "string" && raw.consolidate_model.trim()
      ? raw.consolidate_model.trim()
      : typeof raw.consolidateModel === "string" && raw.consolidateModel.trim()
        ? raw.consolidateModel.trim()
        : null,
    schedule: typeof raw.schedule === "string" && raw.schedule.trim() ? raw.schedule.trim() : null,
    scheduleWorkflow,
    timeZone: typeof raw.timeZone === "string" && raw.timeZone.trim() ? raw.timeZone.trim() : "UTC",
    grant: typeof raw.grantName === "string" && raw.grantName.trim() ? raw.grantName.trim() : name,
    memory: raw.memory ?? raw.grant?.memory ?? true,
    roles,
    brief: briefText,
    workflows,
  };
}

function readPrimesDir(dir) {
  const primes = {};
  const entries = readdirSync(dir, { withFileTypes: true })
    .filter(d => !d.name.startsWith("."))
    .sort((a, b) => a.name.localeCompare(b.name));

  // 1) Nested folder layout (<dir>/<prime>/prime.yaml)
  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    let st;
    try { st = statSync(full); } catch { continue; }
    if (!st.isDirectory() || !existsSync(path.join(full, "prime.yaml"))) continue;
    const briefPath = path.join(full, "brief.md");
    const wfDir = path.join(full, "workflows");
    const workflowFiles = existsSync(wfDir)
      ? readdirSync(wfDir).filter(f => /\.(?:ya?ml)$/i.test(f)).sort().map(file => ({
          file,
          text: readFileSync(path.join(wfDir, file), "utf8"),
        }))
      : [];
    const prime = buildPrime(entry.name, {
      primeYamlText: readFileSync(path.join(full, "prime.yaml"), "utf8"),
      briefText: existsSync(briefPath) ? readFileSync(briefPath, "utf8") : "",
      workflowFiles,
    });
    primes[prime.name] = prime;
  }

  // 2) Flat ConfigMap layout (<dir>/<prime>__prime.yaml, <prime>__brief.md, <prime>__workflows__<wf>.yaml)
  const flat = new Map();
  for (const entry of entries) {
    const full = path.join(dir, entry.name);
    let st;
    try { st = statSync(full); } catch { continue; }
    if (!st.isFile() || !entry.name.includes("__")) continue;
    const parts = entry.name.split("__");
    const primeKey = parts[0];
    if (!flat.has(primeKey)) flat.set(primeKey, { primeYamlText: null, briefText: "", workflowFiles: [] });
    const bucket = flat.get(primeKey);
    if (parts.length === 2 && parts[1] === "prime.yaml") bucket.primeYamlText = readFileSync(full, "utf8");
    else if (parts.length === 2 && parts[1] === "brief.md") bucket.briefText = readFileSync(full, "utf8");
    else if (parts.length === 3 && parts[1] === "workflows" && /\.(?:ya?ml)$/i.test(parts[2])) {
      bucket.workflowFiles.push({ file: parts[2], text: readFileSync(full, "utf8") });
    }
  }
  for (const [primeKey, bucket] of flat.entries()) {
    if (!bucket.primeYamlText || primes[primeKey]) continue;
    const prime = buildPrime(primeKey, bucket);
    primes[prime.name] = prime;
  }

  return primes;
}

export function createPrimesStore(dir, { log = console.log, checkMs = 15_000, now = Date.now } = {}) {
  let checked = -Infinity;
  let state = { sig: null, primes: {}, error: null };

  function load() {
    if (!dir) return;
    try {
      if (!existsSync(dir)) {
        if (state.sig !== "missing") state = { sig: "missing", primes: {}, error: null };
        return;
      }
      const sig = walkStats(dir).join("|");
      if (sig === state.sig) return;
      const primes = readPrimesDir(dir);
      state = { sig, primes, error: null };
    } catch (error) {
      const message = error?.message || String(error);
      if (message !== state.error) log(`prime-runner: could not load primes from ${dir}: ${message}`);
      state = { ...state, error: message };
    }
  }

  return {
    all() {
      const t = now();
      if (t - checked >= checkMs) { checked = t; load(); }
      return state.primes;
    },
    get(name) {
      return this.all()[name] || null;
    },
    error() {
      return state.error;
    },
    reload() {
      checked = now();
      state.sig = null;
      load();
      return state.primes;
    },
  };
}
