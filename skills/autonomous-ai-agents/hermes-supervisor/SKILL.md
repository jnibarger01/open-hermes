---
name: hermes-supervisor
description: "Use when supervising a Hermes agent estate from a deterministic health snapshot."
version: 1.0.0
license: MIT
---

# Hermes Estate Supervisor

The Supervisor observes and correlates Hermes estate state; it is not an
unrestricted autonomous control plane. Run the deterministic collector first:

```bash
hermes supervisor collect --json
hermes supervisor evaluate --observe --json
hermes supervisor evaluate --execute-approved --json
```

## Authority model

Every finding has exactly one classification:

* `AUTO_RECOVERABLE` — only safe, reversible, bounded operations explicitly
  listed in Supervisor policy. No generic retries are allowed.
* `APPROVAL_REQUIRED` — prepare the exact proposal and route it through ACS or
  the existing Hermes approval mechanism. Never run it directly from the
  Supervisor.
* `JACE_REQUIRED` — escalate for human judgment, especially credentials,
  provider/model changes, security, destructive Git actions, deployment, merge,
  conflicting ownership, and repeated unexplained failure.

Fail closed when the authority is unclear. Never merge, deploy, force-reset,
clean, delete branches/worktrees, modify credentials, weaken ACS, or silently
change model/provider configuration.

Phase 2 adds exactly one governed executor: `STALE_KANBAN_CLAIM`. It invokes
only the typed command `hermes kanban reclaim <task_id> --reason <fixed reason>`
after a matching, unexpired ACS approval and strict stale-claim predicates.
The default ceiling is one attempt per incident. Fresh heartbeat, live worker,
identity drift, action mismatch, unavailable/unknown ACS, expired approval, or
replay all fail closed.

## Correlation rules

Use the snapshot evidence, not a second ad-hoc diagnostic shell sweep. Explain
what is unhealthy, why it is unhealthy, the stable finding ID, duration,
observations, prior bounded actions, and the exact supported next command.

The `agent_processes` snapshot section is metadata-only: it contains PID
liveness and session/task identity but never raw command strings or prompts.
Treat a dead PID as evidence about process reachability only; do not infer that
its Kanban task is safe to reclaim without matching task, claim, heartbeat, and
ACS approval evidence.

For `CRON_INFERENCE_DRIFT`, report the affected job, consecutive failures,
previous and current provider/model, and `inference_call_made: false` when the
scheduler reports `drift_skip`. Do not pin the job silently. The operator can
choose the supported command shown by the cron error, for example:

```bash
hermes cron edit <job-id> --provider <provider> --model <model>
```

## Idempotency and escalation

The collector persists incident identity and observation counts in
`~/.hermes/supervisor/state.json`. Unchanged active findings update one record
rather than creating duplicate alerts. A materially changed evidence signature
creates a new finding ID. Recovery attempts must remain bounded by policy; a
failed attempt escalates and must not loop.

Normal healthy runs are quiet. Findings are concise incident reports with
classification, evidence, automatic actions, verification, and recommended
next action.

The scheduled watchdog keeps optional MCP and GitHub probes disabled by default.
Enable them deliberately in `config.yaml` with
`supervisor.watchdog_probe_mcp: true` and/or
`supervisor.watchdog_probe_github: true`; this does not enable recovery.
