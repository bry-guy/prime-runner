# prime-runner

Decoupled prime scheduler, declarative YAML workflow engine (Absurd on Postgres), and out-of-band memory consolidator trigger.

- Holds **no** cluster, app, model, or GitHub push credentials — every `run`, `agent`, `role`, and `consolidate` step executes inside a `workspaced`-managed OpenShell sandbox.
- Reads data-only prime folders from `PRIMES_DIR` (`<prime>/{prime.yaml,brief.md,workflows/*.yaml}`) with mtime reload.
- Installs vendored `sql/absurd.sql` (v0.5.1) + `sql/app.sql` idempotently on startup as database owner (no superuser required).
- Schedules are gated off by default (`PRIME_RUNNER_SCHEDULES=0`) so existing `pi-agents` CronJobs keep running undisturbed until cutover.

## Local test

```bash
npm ci
npm test
```
