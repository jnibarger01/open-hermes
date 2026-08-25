# Hermes Supervisor Phase 2

## Purpose

Hermes Supervisor is a two-layer, read-first estate observer:

1. **Deterministic collector** reads supported Hermes surfaces and bounded
   system/Git probes into one versioned JSON snapshot.
2. **Supervisor policy** correlates snapshot facts, assigns one authority
   classification, persists stable incident state, and emits a concise report.

It is not a replacement for ACS and it is not an unrestricted autonomous
control plane.

## Data flow

```text
Hermes cron/Kanban/MCP APIs + gateway/systemd + bounded Git probes
                              |
                    deterministic health snapshot
                              |
                   pure threshold detectors/IDs
                              |
             ~/.hermes/supervisor/state.json
                              |
              observation report / ACS-ready proposal
```

The collector snapshot includes `agent_processes` when Hermes' local
`processes.json` is readable. Each record contains only session/task identity,
PID, PID liveness, cwd, start time, systemd unit, and parent session metadata.
Raw command strings are intentionally excluded because they can contain prompts,
arguments, or secrets.

## Commands

```bash
# deterministic facts only; no incident persistence
hermes supervisor collect --json

# collect, classify, persist, and route structured ACS proposals
hermes supervisor evaluate --observe --json

# execute only a currently approved, exact stale-claim proposal
hermes supervisor evaluate --execute-approved --json

# inspect persisted active/resolved incident records
hermes supervisor status
```

Use `--repository /absolute/repo` repeatedly to inspect specific Git roots.
Use `--probe-mcp` only when a bounded capability probe is wanted; it may cause
network/process activity and is not enabled by default. `--probe-github` uses
`gh pr view` only for exact worktree branches and remains report-only.

## Authority and recovery policy

Every finding receives exactly one classification:

| Finding | Authority | MVP automatic action |
|---|---|---|
| `READ_ONLY_HEALTH_PROBE` | `AUTO_RECOVERABLE` | No estate mutation |
| `STALE_RUNNING_TASK` | `APPROVAL_REQUIRED` | None; propose supported reclaim/reassign through ACS |
| `STALE_KANBAN_CLAIM` | `APPROVAL_REQUIRED` | One exact approved `hermes kanban reclaim` only |
| `STALE_WORKER_HEARTBEAT` | `APPROVAL_REQUIRED` | None; verify worker/task ownership first |
| `STALE_REVIEW_WORK` | `APPROVAL_REQUIRED` | None; prepare review escalation |
| `STALE_READY_TASK` | `APPROVAL_REQUIRED` | None; do not redispatch silently |
| `PRUNABLE_WORKTREE` | `APPROVAL_REQUIRED` | None; never delete automatically |
| `CRON_FAILURE` | `APPROVAL_REQUIRED` | None; inspect supported cron controls |
| `CRON_INFERENCE_DRIFT` | `JACE_REQUIRED` | None; never pin provider/model silently |
| `REPEATED_TASK_FAILURE` | `JACE_REQUIRED` | None; human root-cause decision |
| `GATEWAY_UNHEALTHY` | `JACE_REQUIRED` | None; no restart from Supervisor |
| `MCP_UNHEALTHY` | `JACE_REQUIRED` | None; no reconnect/auth repair loop |
| `MCP_AUTH_FAILURE` | `JACE_REQUIRED` | None; operator must authenticate manually |
| `VALIDATION_FAILURE` | `JACE_REQUIRED` | None; no bypass of validation |
| `DIRTY_ABANDONED_WORKTREE` | `JACE_REQUIRED` | None; preserve human work |
| `WORKTREE_TASK_ORPHAN` | `JACE_REQUIRED` | None; human ownership decision |

Phase 2 has exactly one governed executor: `STALE_KANBAN_CLAIM`. It requires a
running task, stale age and heartbeat, no confirmed live worker/run, unchanged
task/run/claim identity, unchanged material task fields, one recovery attempt
remaining, and a matching non-expired ACS approval. It invokes only the typed
argv `hermes kanban reclaim <task_id> --reason <fixed-reason>` and independently
verifies claim release and preservation of unrelated fields. Failure becomes
`ESCALATED`; it never retries indefinitely.

The Supervisor must never merge, deploy, push, force-reset, delete branches or
worktrees, discard dirty work, modify credentials, weaken ACS, change model or
provider configuration, or manufacture tasks.

## Implemented detectors

* unhealthy gateway service (`systemctl --user is-active`)
* cron consecutive failures
* cron provider/model drift skips, including previous/current model/provider and
  `inference_call_made: false` when Hermes reports `drift_skip`
* stale Kanban running tasks
* stale Kanban claims eligible for the single governed executor
* stale worker heartbeat
* repeated Kanban task failures
* stale review tasks
* stale ready tasks
* Git-reported prunable worktrees
* opt-in MCP capability probe failures and auth failures
* exact task→worktree and task→branch correlations with confidence/source
* optional exact branch→PR correlations via `gh pr view`
* optional exact branch→PR check results via `gh pr checks`, with explicit
  failed/cancelled/error checks classified as `VALIDATION_FAILURE`

## Persistence and idempotency

`~/.hermes/supervisor/state.json` stores finding ID, first/last observation,
observation count, classification, evidence, recovery attempts, state, and
resolution time. IDs are derived from finding type, resource, and a stable
sorted evidence signature. An unchanged incident updates one record; a changed
signature creates a new incident identity and resolves the old record when it
is no longer observed.

The collector does not write `kanban.db`; it uses existing `kanban_db` read
interfaces. Proposal records and recovery audit entries are linked to the ACS
work-item proposal ID. ACS remains the authority for approval/audit of the
protected mutation. The Supervisor never treats ACS unavailability as approval.

## Scheduling

The observation schedule runs at a 15-minute cadence using Hermes's verified
cron syntax. It is installed deterministically — script and cron registration
together, idempotently, with drift repair — by:

```bash
hermes supervisor install-watchdog            # preserve current enabled state
hermes supervisor install-watchdog --enable   # also force the job enabled
hermes supervisor install-watchdog --disable  # force the job paused
```

Effective shape:

```text
job: hermes-estate-supervisor
schedule: */15 * * * *
script: ~/.hermes/scripts/hermes-supervisor-watchdog.py
mode: no-agent
delivery: local
```

The watchdog reads optional probe switches from `config.yaml`:

```yaml
supervisor:
  watchdog_probe_mcp: false
  watchdog_probe_github: false
```

Both default to `false` so the scheduled job does not create network/process
activity unexpectedly. Set either to `true` only after reviewing the bounded
probe cost and desired evidence coverage.

The watchdog remains observation/proposal-only. It never passes
`--execute-approved`; controlled recovery requires an explicit operator
invocation and matching ACS approval.


## ACS boundary

The Supervisor creates ACS governed work items for approval-required findings.
ACS approval is verified by work-item status, exact requested action, matching
action hash, required approval timestamp, and the documented ten-minute ACS
approval window. Reassignment, scheduler changes, model/provider
changes, worktree cleanup, repository writes, publication, merge, and deploy
remain behind the existing approval/policy path or require Jace.

## Rollback

1. Pause/remove the installed Supervisor cron job using the supported
   `hermes cron pause`/`remove` command.
2. Preserve or archive `~/.hermes/supervisor/state.json` for evidence, or remove
   it after review.
3. Revert the Supervisor code, skill, tests, and documentation additions.

If a stale-claim recovery has been explicitly approved and executed, preserve
the ACS work-item and local audit record; do not attempt an automatic rollback.
No other estate-side mutation is performed, and no pre-existing agent work is
overwritten.

## Known limitations

Phase 2 does not yet correlate full PR/task lifecycle, detect validation
artifacts from arbitrary repositories, infer worker semantics from every
process record, measure token/context usage, detect skipped-but-successless cron transitions,
perform full MCP latency tracking, or infer abandoned worktrees from task/PR
links beyond exact evidence. ACS's current public read API does not expose the
underlying approval row, so the executor conservatively requires the approved
work-item timestamp and documented ten-minute window; missing timestamp fails
closed. Those remain explicit limitations, not fabricated measurements.
