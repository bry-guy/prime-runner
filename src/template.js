// Safe template interpolation ({{ input.service }}, {{ steps.diagnose.reply }}) and minimal
// declarative `when` condition evaluator (no eval / Function).

const PATH_RE = /\{\{\s*([a-zA-Z0-9_.-]+)\s*\}\}/g;

export function lookupPath(scope, dotted) {
  let cur = scope;
  for (const part of String(dotted || "").split(".")) {
    if (cur == null || typeof cur !== "object") return undefined;
    if (part === "__proto__" || part === "constructor" || part === "prototype") return undefined;
    cur = cur[part];
  }
  return cur;
}

const PATH_START_RE = /^\{\{\s*[a-zA-Z0-9_.-]+\s*\}\}/;

export function shellQuote(value) {
  return `'${String(value).replace(/'/g, "'\\''")}'`;
}

export function assertSafeShellTemplate(template) {
  if (typeof template !== "string") return;
  let quote = null;
  for (let i = 0; i < template.length; i++) {
    const ch = template[i];
    if (quote === "'") {
      if (ch === "'") quote = null;
      else if (ch === "{" && PATH_START_RE.test(template.slice(i))) {
        throw new Error("command templates must not wrap {{ ... }} in quotes; interpolated values are shell-quoted automatically");
      }
      continue;
    }
    if (quote === '"') {
      if (ch === "\\" && i + 1 < template.length) { i++; continue; }
      if (ch === '"') quote = null;
      else if (ch === "{" && PATH_START_RE.test(template.slice(i))) {
        throw new Error("command templates must not wrap {{ ... }} in quotes; interpolated values are shell-quoted automatically");
      }
      continue;
    }
    if (ch === "\\" && i + 1 < template.length) { i++; continue; }
    if (ch === "'" || ch === '"') quote = ch;
  }
}

export function renderShellTemplate(value, scope) {
  if (typeof value !== "string") return value;
  assertSafeShellTemplate(value);
  return value.replace(PATH_RE, (_m, key) => {
    const resolved = lookupPath(scope, key);
    if (resolved === undefined || resolved === null) return "''";
    const text = typeof resolved === "object" ? JSON.stringify(resolved) : String(resolved);
    return shellQuote(text);
  });
}

export function renderTemplate(value, scope) {
  if (typeof value === "string") {
    return value.replace(PATH_RE, (_m, key) => {
      const resolved = lookupPath(scope, key);
      if (resolved === undefined || resolved === null) return "";
      return typeof resolved === "object" ? JSON.stringify(resolved) : String(resolved);
    });
  }
  if (Array.isArray(value)) return value.map(item => renderTemplate(item, scope));
  if (value && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, renderTemplate(v, scope)]));
  }
  return value;
}

function parseLiteral(raw) {
  const s = raw.trim();
  if (s === "true") return true;
  if (s === "false") return false;
  if (s === "null") return null;
  if (/^-?\d+(?:\.\d+)?$/.test(s)) return Number(s);
  if ((s.startsWith("\"") && s.endsWith("\"")) || (s.startsWith("'") && s.endsWith("'"))) return s.slice(1, -1);
  return undefined;
}

function resolveExprValue(token, scope) {
  const lit = parseLiteral(token);
  if (lit !== undefined) return lit;
  return lookupPath(scope, token.trim());
}

/**
 * Evaluates a simple `when` expression:
 * - truthy path: `steps.approve.approved`, `!steps.diagnose.ok`
 * - equality / inequality: `steps.diagnose.status == "WARN"`, `input.dryRun != true`
 * - substring check: `steps.diagnose.reply contains "OOMKilled"`
 */
export function evaluateWhen(expr, scope) {
  if (expr === undefined || expr === null || expr === "") return true;
  if (typeof expr === "boolean") return expr;
  const text = String(expr).trim();
  const containsMatch = /^([a-zA-Z0-9_.-]+)\s+contains\s+(.+)$/.exec(text);
  if (containsMatch) {
    const left = resolveExprValue(containsMatch[1], scope);
    const right = resolveExprValue(containsMatch[2], scope);
    return typeof left === "string" && typeof right === "string" && left.includes(right);
  }
  const cmpMatch = /^([a-zA-Z0-9_.-]+)\s*(==|!=)\s*(.+)$/.exec(text);
  if (cmpMatch) {
    const left = resolveExprValue(cmpMatch[1], scope);
    const right = resolveExprValue(cmpMatch[3], scope);
    return cmpMatch[2] === "==" ? left === right : left !== right;
  }
  if (text.startsWith("!")) return !Boolean(lookupPath(scope, text.slice(1).trim()));
  return Boolean(lookupPath(scope, text));
}

/** Parses a duration in seconds (number or "30s" / "5m" / "2h" / "1d"). */
export function parseDurationSeconds(value, fallback = 0) {
  if (value === undefined || value === null || value === "") return fallback;
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  const match = /^(\d+(?:\.\d+)?)\s*(s|m|h|d)?$/i.exec(String(value).trim());
  if (!match) throw new Error(`invalid duration: ${value}`);
  const amount = Number(match[1]);
  const unit = (match[2] || "s").toLowerCase();
  const scale = unit === "d" ? 86400 : unit === "h" ? 3600 : unit === "m" ? 60 : 1;
  return Math.round(amount * scale);
}
