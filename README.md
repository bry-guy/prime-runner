# prime-runner

prime-runner runs **primes**: long-lived, autonomous [Pi](https://github.com/earendil-works/pi) agents with a standing brief, an optional cron schedule, and a set of YAML workflows. It is a companion service to [pi-web](https://github.com/bry-guy/pi-web) and does no agent work itself. Every agent turn, shell command, and memory consolidation runs in a sandbox managed by pi-web's **workspaced** control plane.

What it does:

- Loads prime definitions (YAML and Markdown files) from a directory and reloads them when files change.
- Runs each prime's brief on a cron schedule (off by default; see `PRIME_RUNNER_SCHEDULES`).
- Runs YAML workflows as durable [Absurd](https://github.com/earendil-works/absurd) tasks on Postgres. Steps are checkpointed, so a restarted worker resumes where it stopped.
- Supports human approval gates (`ask` steps) through its HTTP API, pi-web, or Discord.
- Triggers memory consolidation for primes through workspaced.
- Optionally connects a Discord bot so you can get reports, approve runs, and chat with each prime.

prime-runner holds no cluster, model, or GitHub credentials. It only needs Postgres, the workspaced URL (and token, if workspaced requires one), and optional Discord settings.

## How it fits with pi-web

```
browser ──> pi-web ──/api/prime-runner/*──> prime-runner ──> workspaced ──> sandboxed Pi agents
                                                │
                                                └──> Postgres (Absurd queue + run history)
```

- **pi-web** serves `/api/prime-runner/*` by proxying to the URL in its `PI_WEB_PRIME_RUNNER_URL` setting. If that is unset, pi-web's prime UI reports that prime-runner is not configured.
- **workspaced** (part of pi-web) creates and wakes the sandboxes that primes run in. It loads the same prime definitions from `WORKSPACED_PRIMES_DIR` to decide grants, roles, and memory. Point `PRIMES_DIR` here and `WORKSPACED_PRIMES_DIR` there at the same files. In Kubernetes, mount one ConfigMap into both.

## Prime definitions

`PRIMES_DIR` holds one folder per prime:

```
primes/
  labrat/
    prime.yaml
    brief.md
    workflows/
      fix-service.yaml
```

Kubernetes ConfigMaps can't hold nested folders, so a flat layout that uses `__` as the path separator also works: `labrat__prime.yaml`, `labrat__brief.md`, `labrat__workflows__fix-service.yaml`.

### `prime.yaml`

| Field | Default | Meaning |
|---|---|---|
| `name` | folder name | Prime name. Lowercase letters, digits, `.` and `-`; up to 63 characters. |
| `displayName` | capitalized name | Name the prime posts under in Discord. |
| `avatarUrl` | none | Avatar for the prime's Discord webhook. |
| `description` | `""` | Shown in the API and used as the Discord channel topic. |
| `model` | none | Default model for agent steps, for example `anthropic/claude-sonnet-4-5`. |
| `schedule` | none | Cron expression for the standing brief. |
| `timeZone` | `UTC` | Time zone for `schedule`. |
| `grantName` | prime name | workspaced grant to run the prime's sandbox under. |
| `memory` | `true` | Whether to consolidate memory after briefs and on `consolidate` steps. |
| `roles` | `[]` | `<repo>/<role>` roles this prime may call through `role` steps. |

workspaced reads the same file and also uses fields that prime-runner ignores, such as `grant`. See pi-web's documentation for those fields.

### `brief.md`

The prompt for the standing brief. A brief run is one agent turn. If `memory` is on, a consolidation follows it. When Discord is enabled, the reply is posted there.

### `workflows/*.yaml`

```yaml
name: fix-service            # optional; defaults to the file name
description: Restart a broken service after approval
dedupe: "fix {{ input.service }}"   # optional idempotency key template
steps:
  - id: diagnose
    type: agent
    prompt: "Why is {{ input.service }} unhealthy? Reply WARN or OK first."
  - id: approve
    type: ask
    when: steps.diagnose.reply contains "WARN"
    prompt: "Restart {{ input.service }}?"
    timeout: 4h
  - id: restart
    type: run
    when: steps.approve.approved
    command: "kubectl rollout restart deploy/{{ input.service }}"
```

Every step needs a unique `id` and a `type`. Any step can have a `when` condition. Step types:

| Type | Fields | What it does |
|---|---|---|
| `agent` | `prompt`, `model`, `notify`, `consolidate: debounce`, `continueOnError` | Runs one Pi turn in the prime's sandbox. `notify: true` posts the reply to Discord. |
| `role` | `role`, `prompt`, `model`, `continueOnError` | Runs a turn as a role agent. The role must be in the prime's `roles` and granted to the prime in workspaced. |
| `run` | `command`, `continueOnError` | Runs a shell command in the prime's sandbox. Fails the run on a non-zero exit unless `continueOnError: true`. |
| `ask` | `prompt`, `timeout` (default `24h`; `0` waits forever), `abortOnReject` (default `true`) | Waits for approval. A rejection or timeout ends the run unless `abortOnReject: false`. |
| `sleep` | `duration` (or `seconds`) | Durable sleep. |
| `wait` | `command` or `prompt`, `expect` (default `READY`), `interval` (default `60s`), `maxAttempts` (default `30`), `model` | Polls until the command exits 0 or the agent reply contains `expect`. |
| `consolidate` | `model` | Consolidates the prime's memory. Skipped if `memory` is off. |

Templates use `{{ path }}` with `prime.name`, `prime.model`, `input.*`, and `steps.<id>.*` (for example `steps.diagnose.reply`, `steps.check.exitCode`). `when` accepts a path (`steps.approve.approved`), a negated path (`!steps.x.ok`), `==` and `!=` against a literal, and `<path> contains "text"`. Durations are numbers of seconds or strings like `30s`, `5m`, `2h`, `1d`.

## HTTP API

| Method and path | Purpose |
|---|---|
| `GET /healthz` | Liveness check. |
| `GET /v1/primes`, `GET /v1/workflows` | List loaded primes and workflows. |
| `POST /v1/primes/:name/run` | Run the brief now. Optional body: `{ "brief", "input", "dedupe" }`. |
| `POST /v1/workflows/:prime/:workflow/run` | Start a workflow. Optional body: `{ "input", "dedupe" }`. |
| `GET /v1/runs?prime=&status=&limit=`, `GET /v1/runs/:id` | Run history. |
| `POST /v1/runs/:id/approve`, `/reject`, `/cancel` | Decide a pending `ask` step (or standalone `ask_*` id), or cancel a run. |
| `GET /v1/asks?status=&prime=&kind=&mode=&includeShadow=1`, `GET /v1/asks/:id` | List or fetch unified asks (workflow gates and standalone prime asks). |
| `POST /v1/asks` | Create (or dedupe by `dedupeKey`) a standalone prime ask (`mode: "live" \| "shadow"`). |
| `POST /v1/asks/:id/decide`, `/dismiss` | Atomically decide or dismiss a pending ask (`409` if already decided). |
| `GET /v1/primes/:name/memory`, `GET /v1/primes/:name/memory/topics/:slug` | Read the prime's memory through workspaced. |
| `POST /v1/primes/:name/consolidate` | Consolidate memory now. |

When `PRIME_RUNNER_TOKEN` is set, every `/v1/*` route requires `Authorization: Bearer <token>` (`/healthz` stays open). When unset, the API has no authentication, so keep it on a private network.

## Configuration

| Variable | Required | Default | Purpose |
|---|---|---|---|
| `DATABASE_URL` | yes | none | Postgres connection string. |
| `WORKSPACED_URL` | yes | none | Base URL of pi-web's workspaced. |
| `WORKSPACED_TOKEN` | no | none | Bearer token sent to workspaced. |
| `PRIME_RUNNER_TOKEN` | no | none | When set, requires `Authorization: Bearer <token>` on all `/v1/*` API routes. |
| `PRIMES_DIR` | no | `/etc/prime-runner/primes` | Directory of prime definitions. |
| `PRIME_RUNNER_SCHEDULES` | no | off | Set to `1` to run briefs on their `schedule`. |
| `PORT` | no | `3160` | HTTP port. |
| `HOST` | no | `0.0.0.0` | HTTP bind address. |
| `ABSURD_QUEUE` | no | `primes` | Absurd queue name. |
| `ABSURD_CONCURRENCY` | no | `4` | Number of workflow tasks run at once. |
| `CONSOLIDATE_DEBOUNCE_MS` | no | `30000` | Delay before consolidating after chat or `consolidate: debounce` steps. |
| `DISCORD_BOT_TOKEN` | no | none | Discord bot token. Discord is off unless this and `DISCORD_OWNER_USER_ID` are both set. |
| `DISCORD_OWNER_USER_ID` | no | none | The only Discord user whose messages the bot acts on. |
| `DISCORD_GUILD_ID` | no | none | If set, the bot creates a `#<prime>` channel and webhook for each prime in this server. Your messages there approve pending gates (`yes`/`no`) or chat with the prime. If unset, the bot sends DMs and accepts `approve <runId>` / `reject <runId>`. |
| `DISCORD_CATEGORY_NAME` | no | `Primes` | Category that holds the per-prime channels. |
| `PI_WEB_PUBLIC_URL` | no | none | Base UI URL used for links in Discord messages (`<url>/?prime=<prime>&run=<run>`). |
| `PRIME_UI_URL_TEMPLATE` | no | none | Optional URL template for Discord links (replaces `{prime}` and `{run}`; overrides `PI_WEB_PUBLIC_URL`). |

The bot connects to the Discord gateway with the Message Content intent, so enable that intent for the bot in the Discord developer portal. In guild mode, the bot also needs permission to manage channels and webhooks.

## Requirements

- Node.js 22.18 or newer (or the Docker image).
- Postgres. On startup, prime-runner installs the bundled Absurd 0.5.1 schema (`sql/absurd.sql`) if the `absurd` schema is missing, then applies `sql/app.sql` and creates the queue. The database user must be able to create schemas and tables; it does not need superuser.
- A running pi-web workspaced that prime-runner can reach, loading the same prime definitions.

## Running

Locally:

```bash
npm ci
npm test
DATABASE_URL=postgres://user:pass@localhost:5432/primes \
WORKSPACED_URL=http://localhost:3150 \
PRIMES_DIR=./primes \
npm start
```

With Docker. Images are published for `linux/amd64` and `linux/arm64`:

```bash
docker run --rm -p 3160:3160 \
  -e DATABASE_URL=postgres://user:pass@db:5432/primes \
  -e WORKSPACED_URL=http://workspaced:3150 \
  -v "$PWD/primes:/etc/prime-runner/primes:ro" \
  ghcr.io/bry-guy/prime-runner:latest
```

Tags: `latest` follows `main`, and `sha-<full commit sha>` marks each published commit. The Kubernetes Deployment pins a published digest. To roll out a build, update the image tag and digest in `deploy/k8s/deployment.yaml` together; publishing `latest` alone does not change the running version.

On Kubernetes: `deploy/k8s` is the author's own deployment, applied by Argo CD. Use it as a starting point. To run it yourself, change:

- the namespace in `kustomization.yaml`;
- `imagePullSecrets` (`ghcr-pull`), which you can remove if the image is public;
- `WORKSPACED_URL`, which points at the author's in-cluster workspaced Service;
- the Secrets: `prime-runner-db` (key `DATABASE_URL`) and the optional `prime-runner-discord` (keys `bot-token`, `owner-user-id`, `guild-id`, `public-url`);
- the `pi-primes` ConfigMap with your prime definitions, which workspaced should also mount;
- `PRIME_RUNNER_SCHEDULES`, which is `"0"` there; set it to `"1"` to run schedules.

Then set `PI_WEB_PRIME_RUNNER_URL` in pi-web to the Service URL, for example `http://prime-runner.<namespace>.svc.cluster.local:3160`.

## CLI (`bin/inbox.js`)

`bin/inbox.js` joins live `prime-runner` asks/runs, `pi-web` remote sessions, local `switchboard` peers, and read-only `mem.db` manifests into a single terminal triage view:

```bash
node bin/inbox.js                     # NEEDS YOU + ACTIVE summary
node bin/inbox.js --all               # include QUIET / PARKED sessions
node bin/inbox.js snapshot            # bounded (<32 KB) redacted JSON snapshot
node bin/inbox.js decide <id> approve --note "looks safe"
node bin/inbox.js reply <peer> "go ahead with option A"
```

## License

MIT. See [LICENSE](LICENSE).
