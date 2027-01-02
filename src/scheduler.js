// Cron scheduler for prime standing briefs.
// Disabled by default (PRIME_RUNNER_SCHEDULES=0) so existing pi-agents CronJobs stay the sole
// scheduler until cutover is explicitly enabled.
import { Cron } from "croner";

export function createScheduler({ primes, triggerBrief, enabled = false, log = console.log } = {}) {
  const jobs = new Map(); // primeName -> { expr, timeZone, job }

  function sync() {
    if (!enabled) return;
    const current = primes.all();
    for (const [name, entry] of jobs.entries()) {
      const p = current[name];
      const workflow = p?.scheduleWorkflow || "__brief__";
      if (!p || !p.schedule || p.schedule !== entry.expr || p.timeZone !== entry.timeZone || workflow !== entry.workflow) {
        entry.job.stop();
        jobs.delete(name);
      }
    }
    for (const prime of Object.values(current)) {
      if (!prime.schedule) continue;
      if (jobs.has(prime.name)) continue;
      const workflow = prime.scheduleWorkflow || "__brief__";
      try {
        const job = new Cron(prime.schedule, { timezone: prime.timeZone, protect: true }, () => {
          const slot = new Date().toISOString().slice(0, 16);
          triggerBrief(prime.name, { dedupeKey: `schedule:${prime.name}:${slot}`, workflow })
            .catch(err => log(`prime-runner: scheduled run failed for ${prime.name}: ${err?.message || err}`));
        });
        jobs.set(prime.name, { expr: prime.schedule, timeZone: prime.timeZone, workflow, job });
        log(`prime-runner: scheduled ${prime.name} (${prime.schedule} ${prime.timeZone} -> ${workflow})`);
      } catch (err) {
        log(`prime-runner: invalid schedule for ${prime.name} (${prime.schedule}): ${err?.message || err}`);
      }
    }
  }

  function stop() {
    for (const entry of jobs.values()) entry.job.stop();
    jobs.clear();
  }

  return { sync, stop, active: () => [...jobs.keys()] };
}
