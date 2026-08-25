"""
Deterministic Hermes estate Supervisor.

This module intentionally keeps observation separate from policy and mutation.
The collector reads supported Hermes APIs and bounded OS/Git probes. Findings
are pure data with durable identities.

Observation is the default and never mutates estate state. The single
governed mutation is the explicitly-invoked stale-claim recovery
(``hermes supervisor evaluate --execute-approved``), which runs only with a
matching, currently-approved, unexpired ACS work item; anything else must be
added to RECOVERY_POLICIES with an explicit predicate, one-attempt ceiling,
audit record, and verification.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Optional

from hermes_constants import get_hermes_home

CLASSIFICATIONS = ("AUTO_RECOVERABLE", "APPROVAL_REQUIRED", "JACE_REQUIRED")
DEFAULT_THRESHOLDS = {
    "heartbeat_stale_seconds": 15 * 60,
    "running_stale_seconds": 30 * 60,
    "review_stale_seconds": 24 * 60 * 60,
    "ready_stale_seconds": 24 * 60 * 60,
    "max_recovery_attempts": 1,
}

# Fail closed: real mutations are not enabled in the MVP.
RECOVERY_POLICIES = {
    "READ_ONLY_HEALTH_PROBE": "AUTO_RECOVERABLE",
    "STALE_RUNNING_TASK": "APPROVAL_REQUIRED",
    "STALE_KANBAN_CLAIM": "APPROVAL_REQUIRED",
    "STALE_WORKER_HEARTBEAT": "APPROVAL_REQUIRED",
    "STALE_REVIEW_WORK": "APPROVAL_REQUIRED",
    "STALE_READY_TASK": "APPROVAL_REQUIRED",
    "PRUNABLE_WORKTREE": "APPROVAL_REQUIRED",
    "CRON_FAILURE": "APPROVAL_REQUIRED",
    "CRON_INFERENCE_DRIFT": "JACE_REQUIRED",
    "REPEATED_TASK_FAILURE": "JACE_REQUIRED",
    "GATEWAY_UNHEALTHY": "JACE_REQUIRED",
    "MCP_UNHEALTHY": "JACE_REQUIRED",
    "MCP_AUTH_FAILURE": "JACE_REQUIRED",
    "VALIDATION_FAILURE": "JACE_REQUIRED",
    "DIRTY_ABANDONED_WORKTREE": "JACE_REQUIRED",
    "WORKTREE_TASK_ORPHAN": "JACE_REQUIRED",
    "DUPLICATE_WORKTREE_OWNERSHIP": "JACE_REQUIRED",
    "PR_TASK_STATE_DIVERGENCE": "JACE_REQUIRED",
}


def _now() -> int:
    return int(time.time())


def _iso(ts: Optional[int] = None) -> str:
    return datetime.fromtimestamp(ts or _now(), tz=timezone.utc).isoformat()


def _json_safe(value: Any) -> Any:
    if hasattr(value, "__dict__"):
        return {k: _json_safe(v) for k, v in vars(value).items()}
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


def _run(argv: list[str], cwd: Optional[str] = None, timeout: int = 8) -> dict[str, Any]:
    try:
        p = subprocess.run(argv, cwd=cwd, capture_output=True, text=True,
                           timeout=timeout, check=False)
        return {"ok": p.returncode == 0, "returncode": p.returncode,
                "stdout": p.stdout.strip(), "stderr": p.stderr.strip()}
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"ok": False, "error": str(exc), "returncode": None,
                "stdout": "", "stderr": ""}


def _load_config() -> dict[str, Any]:
    try:
        from hermes_cli.config import load_config
        raw = load_config()
        return raw if isinstance(raw, dict) else {}
    except Exception as exc:
        return {"_error": f"config unavailable: {type(exc).__name__}: {exc}"}


def _gateway() -> dict[str, Any]:
    result = _run(["systemctl", "--user", "is-active", "hermes-gateway.service"])
    state = result.get("stdout") or "unknown"
    return {"service": "hermes-gateway.service", "state": state,
            "healthy": state == "active", "probe": "systemctl --user is-active"}


def _cron(config: dict[str, Any], now: int) -> list[dict[str, Any]]:
    try:
        from cron.jobs import load_jobs
        from cron.executions import list_executions
        jobs = load_jobs()
    except Exception as exc:
        return [{"error": f"cron unavailable: {type(exc).__name__}: {exc}"}]
    current_model = (config.get("model") or {}) if isinstance(config.get("model"), dict) else {}
    current_provider = str(current_model.get("provider") or "")
    current_default = str(current_model.get("default") or current_model.get("model") or "")
    out = []
    for job in jobs:
        jid = str(job.get("id") or "")
        rows = list_executions(job_id=jid, limit=50)
        failures = 0
        for row in rows:
            if row.get("status") != "failed":
                break
            failures += 1
        error = str((rows[0] if rows else {}).get("error") or "")
        drift = "drift_skip:" in error or "global inference config drifted" in error
        pinned_provider = str(job.get("model_provider") or job.get("provider") or "")
        pinned_model = str(job.get("model") or "")
        previous_provider = ""
        previous_model = ""
        drift_match = re.search(
            r"provider '([^']+)' -> '([^']+)'.*?model '([^']+)' -> '([^']+)'",
            error,
        )
        if drift_match:
            previous_provider, _drift_current_provider, previous_model, _drift_current_model = drift_match.groups()
        out.append({
            "id": jid, "name": job.get("name"), "enabled": bool(job.get("enabled", True)),
            "schedule": job.get("schedule"), "last_run": job.get("last_run"),
            "consecutive_failures": failures, "last_error": error,
            "drift": drift, "inference_call_made": not drift,
            "configured_provider": pinned_provider or current_provider,
            "configured_model": pinned_model or current_default,
            "previous_provider": previous_provider or pinned_provider or current_provider,
            "previous_model": previous_model or pinned_model or current_default,
            "current_provider": current_provider, "current_model": current_default,
            "runs": rows[:10],
        })
    return out


def _kanban(now: int, thresholds: dict[str, int]) -> dict[str, Any]:
    try:
        from hermes_cli import kanban_db
        boards = kanban_db.list_boards(include_archived=False)
    except Exception as exc:
        return {"boards": [], "error": f"kanban unavailable: {type(exc).__name__}: {exc}"}
    result: dict[str, Any] = {"boards": [], "tasks": [], "agents": []}
    for board in boards:
        slug = str(board.get("slug") or board.get("name") or "default")
        try:
            conn = kanban_db.connect(board=slug)
            tasks = kanban_db.list_tasks(conn, include_archived=False, order_by="created")
            result["boards"].append({"slug": slug, "stats": _json_safe(kanban_db.board_stats(conn))})
            for task in tasks:
                item = _json_safe(task)
                item["board"] = slug
                age_base = task.started_at if task.status == "running" and task.started_at else task.created_at
                item["age_seconds"] = max(0, now - int(age_base or now))
                if task.last_heartbeat_at:
                    item["heartbeat_age_seconds"] = max(0, now - int(task.last_heartbeat_at))
                else:
                    item["heartbeat_age_seconds"] = None
                try:
                    item["runs"] = _json_safe(kanban_db.list_runs(conn, task.id))
                except Exception:
                    item["runs"] = []
                result["tasks"].append(item)
            result["agents"].extend(_json_safe(kanban_db.list_profiles_on_disk()))
            conn.close()
        except Exception as exc:
            result["boards"].append({"slug": slug, "error": f"read failed: {type(exc).__name__}: {exc}"})
    return result


def _mcp(config: dict[str, Any], *, probe: bool = False) -> list[dict[str, Any]]:
    servers = config.get("mcp_servers")
    if not isinstance(servers, dict):
        return []
    out = []
    for name, cfg in servers.items():
        item = {"name": name, "enabled": not (isinstance(cfg, dict) and cfg.get("enabled") is False),
                "transport": "url" if isinstance(cfg, dict) and cfg.get("url") else "stdio",
                "health": "unprobed"}
        if probe and item["enabled"]:
            try:
                from hermes_cli.mcp_config import _probe_single_server
                details: dict[str, Any] = {}
                tools = _probe_single_server(name, cfg, connect_timeout=5, details=details)
                item.update({"health": "healthy", "tool_count": len(tools), "details": details})
            except Exception as exc:
                error_text = str(exc).strip() or type(exc).__name__
                item.update({"health": "unhealthy", "error": error_text[:300],
                             "auth_failure": "auth" in error_text.lower() or "oauth" in error_text.lower()})
        out.append(item)
    return out


def _agent_processes() -> list[dict[str, Any]]:
    """Read Hermes' process registry without exposing prompts or commands."""
    path = get_hermes_home().resolve() / "processes.json"
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    if not isinstance(raw, list):
        return []
    result = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        pid = item.get("pid")
        try:
            pid_value = int(pid) if pid is not None else None
        except (TypeError, ValueError):
            pid_value = None
        alive = False
        if pid_value is not None and pid_value > 0:
            try:
                os.kill(pid_value, 0)
                alive = True
            except (OSError, TypeError, ValueError):
                alive = False
        result.append({
            "session_id": item.get("session_id"),
            "pid": pid_value,
            "pid_alive": alive,
            "cwd": item.get("cwd"),
            "task_id": item.get("task_id"),
            "session_key": item.get("session_key"),
            "started_at": item.get("started_at"),
            "systemd_unit": item.get("systemd_unit"),
            "parent_session_id": item.get("parent_session_id"),
        })
    return result


def _repo_roots(config: dict[str, Any], extra: Optional[Iterable[str]]) -> list[Path]:
    raw = config.get("supervisor", {}) if isinstance(config.get("supervisor"), dict) else {}
    values = list(raw.get("repositories") or []) + list(extra or [])
    if not values:
        values = [os.getcwd()]
    roots = []
    for value in values:
        path = Path(str(value)).expanduser().resolve()
        if (path / ".git").exists() and path not in roots:
            roots.append(path)
    return roots


def _worktrees(config: dict[str, Any], extra_roots: Optional[Iterable[str]]) -> list[dict[str, Any]]:
    out = []
    for root in _repo_roots(config, extra_roots):
        listing = _run(["git", "worktree", "list", "--porcelain"], cwd=str(root))
        if not listing["ok"]:
            out.append({"repo": str(root), "error": listing.get("stderr") or listing.get("error")})
            continue
        entries: list[dict[str, Any]] = []
        current: dict[str, Any] = {}
        for line in listing["stdout"].splitlines() + [""]:
            if not line:
                if current:
                    entries.append(current)
                    current = {}
                continue
            key, _, value = line.partition(" ")
            if key == "worktree":
                current["path"] = value
            elif key == "HEAD":
                current["head"] = value
            elif key == "branch":
                current["branch"] = value.removeprefix("refs/heads/")
            elif key == "prunable":
                current["prunable"] = value
            elif key == "detached":
                current["detached"] = True
        for entry in entries:
            path = Path(entry.get("path", ""))
            if path.is_dir():
                status = _run(["git", "status", "--porcelain"], cwd=str(path))
                entry["dirty"] = bool(status.get("stdout"))
            else:
                entry["dirty"] = False
            entry["repo"] = str(root)
        out.extend(entries)
    return out


def _correlations(kanban: dict[str, Any], worktrees: list[dict[str, Any]], *, probe_github: bool = False) -> list[dict[str, Any]]:
    """Build only exact/evidence-backed task/worktree/branch/PR relations."""
    tasks = kanban.get("tasks") or []
    relations: list[dict[str, Any]] = []
    for worktree in worktrees:
        path = worktree.get("path")
        branch = worktree.get("branch")
        matches = [task for task in tasks if path and task.get("workspace_path") == path]
        if len(matches) == 1:
            task = matches[0]
            relations.append({"kind": "task_worktree", "task_id": task.get("id"), "worktree": path,
                              "branch": branch, "confidence": 1.0,
                              "source": "kanban.workspace_path == git.worktree.path",
                              "task_status": task.get("status")})
        elif len(matches) > 1:
            relations.append({"kind": "ambiguous_task_worktree", "worktree": path,
                              "task_ids": [task.get("id") for task in matches], "confidence": 1.0,
                              "source": "multiple exact Kanban workspace_path matches"})
        if branch:
            branch_matches = [task for task in tasks if task.get("branch_name") == branch]
            if len(branch_matches) == 1:
                relations.append({"kind": "task_branch", "task_id": branch_matches[0].get("id"),
                                  "branch": branch, "confidence": 1.0,
                                  "source": "kanban.branch_name == git.worktree.branch",
                                  "task_status": branch_matches[0].get("status")})
            elif len(branch_matches) > 1:
                relations.append({"kind": "ambiguous_task_branch", "branch": branch,
                                  "task_ids": [task.get("id") for task in branch_matches], "confidence": 1.0,
                                  "source": "multiple exact Kanban branch_name matches"})
            if probe_github and shutil.which("gh"):
                pr = _run(["gh", "pr", "view", branch, "--json", "number,state,url,headRefName"], cwd=worktree.get("repo"), timeout=8)
                if pr.get("ok"):
                    try:
                        pr_data = json.loads(pr["stdout"])
                        checks = _run(
                            ["gh", "pr", "checks", branch, "--json", "name,state,bucket,workflow,link"],
                            cwd=worktree.get("repo"), timeout=8,
                        )
                        if checks.get("ok") or checks.get("returncode") == 8:
                            try:
                                pr_data["checks"] = json.loads(checks.get("stdout") or "[]")
                            except json.JSONDecodeError:
                                pr_data["checks_error"] = "gh returned malformed checks JSON"
                        else:
                            pr_data["checks_error"] = (checks.get("stderr") or checks.get("error") or "checks probe failed")[:300]
                        relations.append({"kind": "branch_pr", "branch": branch, "pr": pr_data,
                                          "confidence": 1.0, "source": "gh pr view/checks exact branch"})
                    except json.JSONDecodeError:
                        relations.append({"kind": "branch_pr_probe_error", "branch": branch,
                                          "confidence": 0.0, "source": "gh returned malformed JSON"})
    return relations


def collect_snapshot(*, now: Optional[int] = None, probe_mcp: bool = False,
                     repositories: Optional[Iterable[str]] = None, probe_github: bool = False) -> dict[str, Any]:
    now = int(now or _now())
    config = _load_config()
    thresholds = dict(DEFAULT_THRESHOLDS)
    supervisor_cfg = dict(config.get("supervisor") or {}) if isinstance(config.get("supervisor"), dict) else {}
    for key in thresholds:
        try:
            thresholds[key] = int(supervisor_cfg.get(key, thresholds[key]))
        except (TypeError, ValueError):
            pass
    kanban = _kanban(now, thresholds)
    worktrees = _worktrees(config, repositories)
    return {
        "generated_at": _iso(now), "generated_at_epoch": now,
        "version": 1, "thresholds": thresholds,
        "gateway": _gateway(), "cron": _cron(config, now),
        "kanban": kanban, "worktrees": worktrees,
        "agent_processes": _agent_processes(),
        "correlations": _correlations(kanban, worktrees, probe_github=probe_github),
        "mcp": _mcp(config, probe=probe_mcp),
        "usage": {"available": False, "reason": "No stable estate-wide usage metric exposed by Hermes"},
        "config_view": {"provider": (config.get("model") or {}).get("provider") if isinstance(config.get("model"), dict) else None,
                        "model": (config.get("model") or {}).get("default") if isinstance(config.get("model"), dict) else None},
    }


def _finding(kind: str, resource: str, problem: str, evidence: dict[str, Any], *, severity: str = "warning") -> dict[str, Any]:
    signature = json.dumps(evidence, sort_keys=True, default=str, separators=(",", ":"))
    fid = hashlib.sha256(f"{kind}|{resource}|{signature}".encode()).hexdigest()[:20]
    return {"id": fid, "finding_type": kind, "resource": resource,
            "classification": RECOVERY_POLICIES.get(kind, "JACE_REQUIRED"),
            "severity": severity, "problem": problem, "evidence": evidence,
            "detected_at": _iso()}


def detect_findings(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    findings: list[dict[str, Any]] = []
    thresholds = snapshot.get("thresholds") or DEFAULT_THRESHOLDS
    gateway = snapshot.get("gateway") or {}
    if gateway and gateway.get("healthy") is False:
        findings.append(_finding("GATEWAY_UNHEALTHY", gateway.get("service", "gateway"),
                                 "Gateway service is not active", gateway, severity="critical"))
    for job in snapshot.get("cron") or []:
        if job.get("error"):
            continue
        if job.get("drift"):
            findings.append(_finding("CRON_INFERENCE_DRIFT", str(job.get("id")),
                "Cron execution is skipped because its inference configuration drifted",
                {k: job.get(k) for k in ("name", "consecutive_failures", "previous_provider", "previous_model", "current_provider", "current_model", "inference_call_made", "last_error")}, severity="error"))
        elif int(job.get("consecutive_failures") or 0) > 0:
            findings.append(_finding("CRON_FAILURE", str(job.get("id")), "Cron job has consecutive failed executions",
                {k: job.get(k) for k in ("name", "consecutive_failures", "last_error")}, severity="error"))
    for task in (snapshot.get("kanban") or {}).get("tasks") or []:
        tid = str(task.get("id"))
        if int(task.get("consecutive_failures") or 0) > 0:
            findings.append(_finding("REPEATED_TASK_FAILURE", tid, "Kanban task has repeated failed attempts",
                {k: task.get(k) for k in ("title", "status", "assignee", "consecutive_failures", "last_failure_error")}, severity="error"))
        hb_age = task.get("heartbeat_age_seconds")
        if task.get("status") == "running" and int(task.get("age_seconds") or 0) >= thresholds["running_stale_seconds"]:
            if hb_age is not None and int(hb_age) >= thresholds["heartbeat_stale_seconds"]:
                findings.append(_finding("STALE_KANBAN_CLAIM", tid, "Running Kanban claim and worker heartbeat are stale",
                    {k: task.get(k) for k in ("id", "title", "board", "assignee", "status", "age_seconds", "heartbeat_age_seconds", "current_run_id", "worker_pid", "claim_lock", "claim_expires")}, severity="error"))
            else:
                findings.append(_finding("STALE_RUNNING_TASK", tid, "Task has remained running beyond the configured threshold",
                    {k: task.get(k) for k in ("title", "assignee", "age_seconds", "current_run_id", "worker_pid")}, severity="error"))
        if task.get("status") == "running" and hb_age is not None and int(hb_age) >= thresholds["heartbeat_stale_seconds"] and int(task.get("age_seconds") or 0) < thresholds["running_stale_seconds"]:
            findings.append(_finding("STALE_WORKER_HEARTBEAT", tid, "Running worker heartbeat is stale",
                {k: task.get(k) for k in ("title", "assignee", "heartbeat_age_seconds", "worker_pid")}, severity="error"))
        if task.get("status") == "review" and int(task.get("age_seconds") or 0) >= thresholds["review_stale_seconds"]:
            findings.append(_finding("STALE_REVIEW_WORK", tid, "Review task has waited beyond the configured threshold",
                {k: task.get(k) for k in ("title", "assignee", "age_seconds")}, severity="warning"))
        if task.get("status") == "ready" and int(task.get("age_seconds") or 0) >= thresholds["ready_stale_seconds"]:
            findings.append(_finding("STALE_READY_TASK", tid, "Ready task has not been dispatched within the configured threshold",
                {k: task.get(k) for k in ("title", "assignee", "age_seconds")}, severity="warning"))
    for server in snapshot.get("mcp") or []:
        if server.get("health") == "unhealthy":
            kind = "MCP_AUTH_FAILURE" if server.get("auth_failure") else "MCP_UNHEALTHY"
            findings.append(_finding(kind, str(server.get("name")), "MCP server health probe failed",
                {k: server.get(k) for k in ("name", "health", "error", "auth_failure")}, severity="error"))
    for wt in snapshot.get("worktrees") or []:
        if wt.get("prunable"):
            findings.append(_finding("PRUNABLE_WORKTREE", wt.get("path", "unknown"), "Git reports a prunable worktree",
                {k: wt.get(k) for k in ("repo", "path", "branch", "prunable", "dirty")}, severity="warning"))
    for relation in snapshot.get("correlations") or []:
        if relation.get("kind") in {"ambiguous_task_worktree", "ambiguous_task_branch"}:
            findings.append(_finding("DUPLICATE_WORKTREE_OWNERSHIP", str(relation.get("worktree") or relation.get("branch")),
                "Multiple active Kanban tasks claim the same worktree or branch",
                relation, severity="critical"))
        if relation.get("kind") == "task_worktree" and relation.get("task_status") in {"done", "archived"}:
            findings.append(_finding("WORKTREE_TASK_ORPHAN", str(relation.get("worktree")),
                "A Git worktree is still linked to a resolved Kanban task",
                relation, severity="warning"))
        if relation.get("kind") == "branch_pr":
            pr = relation.get("pr") or {}
            failed_checks = [
                check for check in (pr.get("checks") or [])
                if str(check.get("bucket") or "").lower() in {"fail", "cancel"}
                or str(check.get("state") or "").upper() in {"FAILURE", "ERROR", "CANCELLED"}
            ]
            if failed_checks:
                findings.append(_finding("VALIDATION_FAILURE", str(relation.get("branch")),
                    "GitHub reports failed or cancelled validation checks for the branch",
                    {"branch": relation.get("branch"), "pr": {k: pr.get(k) for k in ("number", "state", "url", "headRefName")},
                     "failed_checks": failed_checks}, severity="error"))
    return findings


def state_path() -> Path:
    return get_hermes_home().resolve() / "supervisor" / "state.json"


def load_state(path: Optional[Path] = None) -> dict[str, Any]:
    path = path or state_path()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {"incidents": {}}
    except (OSError, json.JSONDecodeError):
        return {"incidents": {}}


def save_state(state: dict[str, Any], path: Optional[Path] = None) -> None:
    path = path or state_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def persist_findings(findings: list[dict[str, Any]], *, path: Optional[Path] = None,
                     now: Optional[int] = None) -> dict[str, Any]:
    now = int(now or _now())
    state = load_state(path)
    incidents = state.setdefault("incidents", {})
    active = set()
    for finding in findings:
        fid = finding["id"]
        active.add(fid)
        previous = incidents.get(fid)
        if previous:
            finding["first_observed_at"] = previous.get("first_observed_at", finding["detected_at"])
            finding["observations"] = int(previous.get("observations", 0)) + 1
            finding["recovery_attempts"] = int(previous.get("recovery_attempts", 0))
            finding["last_action"] = previous.get("last_action")
            finding["state"] = previous.get("state") if previous.get("state") in {"WAITING_APPROVAL", "APPROVED", "RECOVERING", "ESCALATED"} else "DETECTED"
            if previous.get("proposal"):
                finding["proposal"] = previous["proposal"]
            if previous.get("audit"):
                finding["audit"] = previous["audit"]
        else:
            finding["first_observed_at"] = finding["detected_at"]
            finding["observations"] = 1
            finding["recovery_attempts"] = 0
            finding["state"] = "DETECTED"
        incidents[fid] = finding
    for fid, incident in incidents.items():
        if fid not in active and incident.get("state") not in {"RESOLVED"}:
            incident["state"] = "RESOLVED"
            incident["resolved_at"] = _iso(now)
    state["last_run_at"] = _iso(now)
    state["last_snapshot_at"] = _iso(now)
    save_state(state, path)
    return state


class ACSUnavailable(RuntimeError):
    """ACS could not be reached or authenticated; this is never approval."""


class ACSClient:
    """Minimal authenticated client for ACS's existing work-item contract."""

    def __init__(self, base_url: str, token: str, actor: str = "hermes-supervisor", *, opener=None):
        if not base_url or not token:
            raise ACSUnavailable("ACS base URL or bearer token is unavailable")
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.actor = actor
        self.opener = opener or urllib.request.urlopen

    def _request(self, method: str, path: str, body: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        payload = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        request = urllib.request.Request(
            self.base_url + path,
            data=payload,
            method=method,
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
        )
        try:
            with self.opener(request, timeout=8) as response:
                raw = response.read(256 * 1024)
                value = json.loads(raw.decode("utf-8"))
                if not isinstance(value, dict):
                    raise ACSUnavailable("ACS returned a non-object response")
                return value
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            raise ACSUnavailable(f"ACS request failed: {type(exc).__name__}") from exc

    def create_proposal(self, proposal: dict[str, Any]) -> dict[str, Any]:
        action = proposal["typed_action"]
        command = _proposal_reclaim_argv(action)
        body = {
            "title": f"Hermes Supervisor proposal: {proposal['finding_type']} {proposal['resource_id']}",
            "requester": "agent",
            "requesterSubject": self.actor,
            "intent": proposal["reason"],
            "target": {"cwd": proposal["execution_cwd"]},
            "requestedActions": [{
                "kind": "shell",
                "description": proposal["exact_action"],
                "params": {
                    "command": command,
                    "cwd": proposal["execution_cwd"],
                    "write": True,
                    "network": False,
                    "destructive": False,
                    "supervisor_binding": {
                        "finding_id": action["finding_id"], "task_id": action["task_id"],
                        "run_id": action["run_id"], "proposal_id": action["proposal_id"],
                        "approval_id": action["approval_id"], "action_type": action["kind"],
                        "expiry": proposal["expiry"],
                    },
                },
            }],
            "risk": proposal["risk"],
        }
        response = self._request("POST", "/work-items", body)
        work_item_id = response.get("id") or response.get("workItemId")
        if not work_item_id:
            raise ACSUnavailable("ACS proposal response did not contain a work-item id")
        return {"work_item_id": str(work_item_id), "status": response.get("status"), "response": response}

    def get_work_item(self, work_item_id: str) -> dict[str, Any]:
        response = self._request("GET", f"/work-items/{work_item_id}")
        item = response.get("workItem", response)
        if not isinstance(item, dict):
            raise ACSUnavailable("ACS work-item response was malformed")
        return item

    def verify_approved_proposal(self, proposal: dict[str, Any]) -> dict[str, Any]:
        item = self.get_work_item(str(proposal["acs_work_item_id"]))
        if item.get("status") != "approved":
            raise ACSUnavailable(f"ACS proposal is not approved: {item.get('status')!r}")
        # ACS's public read contract does not expose approval_records. The
        # approved work-item timestamp is the only safe public approval-time
        # signal; require it and apply ACS's documented 10-minute default.
        updated_at = item.get("updatedAt")
        if not updated_at:
            raise ACSUnavailable("ACS approval timestamp is unavailable")
        try:
            if time.time() >= datetime.fromisoformat(str(updated_at).replace("Z", "+00:00")).timestamp() + 600:
                raise ACSUnavailable("ACS approval is expired")
        except ValueError as exc:
            raise ACSUnavailable("ACS approval timestamp is malformed") from exc
        actions = item.get("requestedActions")
        if not isinstance(actions, list) or len(actions) != 1:
            raise ACSUnavailable("ACS proposal action set is not exactly one action")
        action = actions[0]
        expected = proposal["typed_action"]
        params = action.get("params") if isinstance(action, dict) else None
        expected_command = _proposal_reclaim_argv(expected)
        expected_binding = {
            "finding_id": expected.get("finding_id"), "task_id": expected.get("task_id"),
            "run_id": expected.get("run_id"), "proposal_id": expected.get("proposal_id"),
            "approval_id": expected.get("approval_id"), "action_type": expected.get("kind"),
            "expiry": proposal.get("expiry"),
        }
        if (
            not isinstance(action, dict)
            or action.get("kind") != "shell"
            or action.get("description") != proposal["exact_action"]
            or not isinstance(params, dict)
            or params.get("command") != expected_command
            or params.get("cwd") != proposal.get("execution_cwd")
            or params.get("write") is not True
            or params.get("destructive") is not False
            or params.get("network") is not False
            or params.get("supervisor_binding") != expected_binding
        ):
            raise ACSUnavailable("ACS approved action does not exactly match the requested typed reclaim action")
        expected_hash = _acs_action_hash(item, action)
        if expected_hash != proposal.get("action_hash"):
            raise ACSUnavailable("ACS approved action hash does not match the Supervisor proposal")
        if expected.get("approval_id") != "pending":
            raise ACSUnavailable("Supervisor proposal approval binding is malformed")
        verified = dict(item)
        verified["_supervisor_approval_id"] = _approval_identity(str(proposal["acs_work_item_id"]), expected_hash)
        return verified


def _acs_action_hash(work_item: dict[str, Any], action: dict[str, Any]) -> str:
    """Match ACS policy-gate actionFingerprint for the supported shell action."""
    params = action.get("params") or {}
    context = {
        "requester": work_item.get("requester"),
        "risk": work_item.get("risk"),
        "action": {"kind": action.get("kind"), "description": action.get("description"), "params": params},
        "command": params.get("command"),
        "cwd": params.get("cwd") or (work_item.get("target") or {}).get("cwd"),
        "destructive": params.get("destructive"),
        "network": params.get("network"),
        "write": params.get("write"),
    }
    return hashlib.sha256(json.dumps(context, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()


def _acs_client_from_config(config: Optional[dict[str, Any]] = None) -> Optional[ACSClient]:
    config = config or _load_config()
    raw = config.get("supervisor", {}) if isinstance(config.get("supervisor"), dict) else {}
    acs = raw.get("acs", {}) if isinstance(raw.get("acs"), dict) else {}
    base_url = str(acs.get("base_url") or "http://127.0.0.1:3000")
    token_env = str(acs.get("token_env") or "ACS_GATEWAY_TOKEN")
    token = os.environ.get(token_env, "")
    if not token:
        return None
    return ACSClient(base_url, token, str(acs.get("actor") or "hermes-supervisor"))


def _typed_reclaim_action(finding: dict[str, Any], proposal_id: str) -> dict[str, Any]:
    evidence = finding.get("evidence") or {}
    return {
        "kind": "ReclaimStaleClaim",
        "finding_id": str(finding["id"]),
        "task_id": str(finding["resource"]),
        "run_id": evidence.get("current_run_id"),
        "proposal_id": proposal_id,
        "approval_id": "pending",
    }


def _reclaim_argv(action: dict[str, Any]) -> list[str]:
    if action.get("kind") != "ReclaimStaleClaim":
        raise ACSUnavailable("unsupported Supervisor typed action")
    required = ("finding_id", "task_id", "proposal_id", "approval_id")
    if any(not action.get(key) for key in required) or action.get("approval_id") == "pending":
        raise ACSUnavailable("typed reclaim action is not approval-bound")
    task_id = str(action["task_id"])
    if not task_id or any(part == "" for part in task_id.split()):
        raise ACSUnavailable("typed reclaim task ID is malformed")
    return ["hermes", "kanban", "reclaim", task_id, "--reason", f"Supervisor approved stale claim recovery {action['finding_id']}"]


def _proposal_reclaim_argv(action: dict[str, Any]) -> list[str]:
    if action.get("kind") != "ReclaimStaleClaim":
        raise ACSUnavailable("unsupported Supervisor typed action")
    required = ("finding_id", "task_id", "proposal_id")
    if any(not action.get(key) for key in required):
        raise ACSUnavailable("typed reclaim action is incomplete")
    task_id = str(action["task_id"])
    return ["hermes", "kanban", "reclaim", task_id, "--reason", f"Supervisor approved stale claim recovery {action['finding_id']}"]


def _approval_identity(work_item_id: str, action_hash: str) -> str:
    return hashlib.sha256(json.dumps(
        {"actionHash": action_hash, "workItemId": work_item_id},
        sort_keys=True, separators=(",", ":"), ensure_ascii=False,
    ).encode()).hexdigest()


def build_proposal(finding: dict[str, Any], *, run_id: str, now: Optional[int] = None) -> dict[str, Any]:
    now = now or _now()
    proposal_id = f"sup-prop-{finding['id']}"
    action = _typed_reclaim_action(finding, proposal_id) if finding["finding_type"] == "STALE_KANBAN_CLAIM" else {
        "kind": finding["finding_type"], "finding_id": finding["id"], "task_id": finding["resource"],
        "run_id": None, "proposal_id": proposal_id, "approval_id": "pending",
    }
    exact_argv = _proposal_reclaim_argv(action) if finding["finding_type"] == "STALE_KANBAN_CLAIM" else []
    execution_cwd = str(Path.cwd())
    proposal = {
        "proposal_id": proposal_id, "finding_id": finding["id"],
        "finding_type": finding["finding_type"], "resource_id": finding["resource"],
        "classification": finding["classification"], "current_evidence": finding.get("evidence", {}),
        "proposed_mutation": action["kind"], "exact_action": " ".join(exact_argv),
        "typed_action": action, "execution_cwd": execution_cwd,
        "reason": finding.get("problem", "Supervisor recovery proposal"),
        "risk": "medium", "preconditions": [
            "task is RUNNING", "heartbeat and claim are stale", "worker execution is not confirmed live",
            "task/run identity and material state still match", "recovery attempt ceiling is not exceeded",
            "approved typed action and ACS approval identity still match",
        ],
        "rollback_procedure": "No automatic rollback; stop and use the supported Kanban dispatch/reassignment path after review.",
        "validation_procedure": "Re-read task, claim, heartbeat, and run state; confirm claim release and preserve unrelated fields.",
        "recovery_attempt_count": int(finding.get("recovery_attempts", 0)),
        "originating_supervisor_run": run_id, "timestamp": _iso(now), "expiry": _iso(now + 600), "route_status": "LOCAL_ONLY",
    }
    acs_action = {
        "kind": "shell", "description": proposal["exact_action"],
        "params": {
            "command": exact_argv, "cwd": execution_cwd, "write": True, "network": False, "destructive": False,
            "supervisor_binding": {
                "finding_id": action["finding_id"], "task_id": action["task_id"],
                "run_id": action["run_id"], "proposal_id": action["proposal_id"],
                "approval_id": action["approval_id"], "action_type": action["kind"], "expiry": proposal["expiry"],
            },
        },
    }
    proposal["action_hash"] = _acs_action_hash(
        {"requester": "agent", "risk": proposal["risk"], "target": {"cwd": execution_cwd}},
        acs_action,
    )
    return proposal


def _append_audit(incident: dict[str, Any], event: dict[str, Any]) -> None:
    incident.setdefault("audit", []).append({"timestamp": _iso(), "actor": "hermes-supervisor", **event})


def route_approval_proposals(result: dict[str, Any], *, acs_client: Optional[ACSClient] = None) -> None:
    state = load_state(Path(result["state_path"]))
    for incident in result.get("findings", []):
        if incident.get("classification") != "APPROVAL_REQUIRED":
            continue
        proposal = incident.get("proposal")
        if not proposal:
            proposal = build_proposal(incident, run_id=result["snapshot"].get("generated_at", "unknown"))
            incident["proposal"] = proposal
            _append_audit(incident, {"event": "proposal.created", "proposal_id": proposal["proposal_id"], "resource": incident["resource"]})
        if proposal.get("route_status") == "SUBMITTED":
            incident["state"] = "WAITING_APPROVAL"
            continue
        if acs_client is None:
            proposal["route_status"] = "ACS_UNAVAILABLE"
            proposal["route_error"] = "ACS client unavailable; no approval implied"
            incident["state"] = "WAITING_APPROVAL"
            _append_audit(incident, {"event": "proposal.route_failed", "proposal_id": proposal["proposal_id"], "reason": proposal["route_error"]})
        else:
            try:
                routed = acs_client.create_proposal(proposal)
                proposal.update({"acs_work_item_id": routed["work_item_id"], "acs_status": routed.get("status"), "route_status": "SUBMITTED"})
                incident["state"] = "WAITING_APPROVAL"
                _append_audit(incident, {"event": "proposal.submitted", "proposal_id": proposal["proposal_id"], "acs_work_item_id": routed["work_item_id"], "acs_decision": "pending"})
            except ACSUnavailable as exc:
                proposal["route_status"] = "ACS_UNAVAILABLE"
                proposal["route_error"] = str(exc)
                incident["state"] = "WAITING_APPROVAL"
                _append_audit(incident, {"event": "proposal.route_failed", "proposal_id": proposal["proposal_id"], "reason": "ACS unavailable; no approval implied"})
        state["incidents"][incident["id"]] = incident
    save_state(state, Path(result["state_path"]))


def _task_from_snapshot(snapshot: dict[str, Any], task_id: str) -> Optional[dict[str, Any]]:
    return next((task for task in (snapshot.get("kanban") or {}).get("tasks", []) if str(task.get("id")) == task_id), None)


def _pid_is_live(pid: Any) -> bool:
    if pid is None:
        return False
    try:
        return int(pid) > 0 and os.kill(int(pid), 0) is None
    except (OSError, TypeError, ValueError):
        return False


def execute_approved_stale_claim(incident: dict[str, Any], snapshot: dict[str, Any], *, acs_client: Optional[ACSClient], runner=_run) -> dict[str, Any]:
    """Execute exactly one typed, ACS-approved Kanban reclaim action."""
    if incident.get("finding_type") != "STALE_KANBAN_CLAIM":
        return {"ok": False, "reason": "unsupported mutation type"}
    thresholds = snapshot.get("thresholds") or DEFAULT_THRESHOLDS
    max_attempts = int(thresholds.get("max_recovery_attempts", DEFAULT_THRESHOLDS["max_recovery_attempts"]))
    if int(incident.get("recovery_attempts", 0)) >= max_attempts:
        return {"ok": False, "reason": "recovery attempt ceiling reached"}
    proposal = incident.get("proposal") or {}
    if proposal.get("route_status") != "SUBMITTED" or not proposal.get("acs_work_item_id"):
        return {"ok": False, "reason": "ACS proposal is not submitted; approval is not implied"}
    if acs_client is None:
        return {"ok": False, "reason": "ACS unavailable; approval cannot be verified"}
    try:
        approved = acs_client.verify_approved_proposal(proposal)
    except ACSUnavailable as exc:
        incident["state"] = "ESCALATED"
        _append_audit(incident, {"event": "recovery.blocked", "reason": str(exc), "verification": "ACS approval not verified"})
        return {"ok": False, "reason": str(exc)}
    approval_id = approved.get("_supervisor_approval_id")
    if not approval_id:
        incident["state"] = "ESCALATED"
        return {"ok": False, "reason": "ACS approval identity is unavailable"}
    approved_action = dict(proposal["typed_action"])
    approved_action["approval_id"] = approval_id
    if approved_action.get("finding_id") != incident.get("id") or approved_action.get("task_id") != incident.get("resource"):
        incident["state"] = "ESCALATED"
        return {"ok": False, "reason": "typed action finding/task binding mismatch"}
    try:
        command = _reclaim_argv(approved_action)
    except ACSUnavailable as exc:
        incident["state"] = "ESCALATED"
        return {"ok": False, "reason": str(exc)}
    # Re-read all Kanban facts immediately before the mutation. The caller's
    # original snapshot is evidence for the finding, not execution authority.
    current_snapshot = collect_snapshot()
    task_id = str(incident["resource"])
    current = _task_from_snapshot(current_snapshot, task_id)
    evidence = incident.get("evidence") or {}
    if not current or current.get("status") != "running":
        incident["state"] = "ESCALATED"
        return {"ok": False, "reason": "task is no longer running"}
    if current.get("current_run_id") != evidence.get("current_run_id") or current.get("claim_lock") != evidence.get("claim_lock"):
        incident["state"] = "ESCALATED"
        return {"ok": False, "reason": "task/run identity or claim changed"}
    for key in ("title", "board", "assignee", "workspace_path", "branch_name"):
        if evidence.get(key) is not None and current.get(key) != evidence.get(key):
            incident["state"] = "ESCALATED"
            return {"ok": False, "reason": f"task materially changed: {key}"}
    if int(current.get("heartbeat_age_seconds") or 0) < int(thresholds.get("heartbeat_stale_seconds", DEFAULT_THRESHOLDS["heartbeat_stale_seconds"])):
        incident["state"] = "ESCALATED"
        return {"ok": False, "reason": "heartbeat is fresh"}
    if int(current.get("age_seconds") or 0) < int(thresholds.get("running_stale_seconds", DEFAULT_THRESHOLDS["running_stale_seconds"])):
        incident["state"] = "ESCALATED"
        return {"ok": False, "reason": "running claim is not stale"}
    if _pid_is_live(current.get("worker_pid")):
        incident["state"] = "ESCALATED"
        return {"ok": False, "reason": "worker process is confirmed live"}
    for run in current.get("runs") or []:
        if run.get("id") == current.get("current_run_id") and run.get("status") in {"running", "claimed"} and _pid_is_live(run.get("worker_pid")):
            incident["state"] = "ESCALATED"
            return {"ok": False, "reason": "current execution is confirmed live"}
    pre = {
        "finding_id": incident.get("id"), "proposal_id": proposal.get("proposal_id"), "approval_id": approval_id,
        "task": {k: current.get(k) for k in ("id", "status", "assignee", "claim_lock", "claim_expires", "current_run_id", "worker_pid", "last_heartbeat_at", "heartbeat_age_seconds", "age_seconds", "title", "body", "branch_name", "workspace_path")},
        "run_history": current.get("runs") or [],
    }
    result = runner(command, cwd=proposal["execution_cwd"], timeout=30)
    incident["recovery_attempts"] = int(incident.get("recovery_attempts", 0)) + 1
    incident["state"] = "RECOVERING"
    _append_audit(incident, {"event": "recovery.started", "proposal_id": proposal["proposal_id"], "resource": task_id, "pre_action_evidence": pre, "requested_action": approved_action, "exact_command": command, "acs_decision": "approved", "recovery_attempt_count": incident["recovery_attempts"]})
    if not result.get("ok"):
        incident["state"] = "FAILED"
        _append_audit(incident, {"event": "recovery.failed", "proposal_id": proposal["proposal_id"], "result": {"returncode": result.get("returncode"), "stderr": result.get("stderr", "")[:500]}, "verification": "not run"})
        incident["state"] = "ESCALATED"
        return {"ok": False, "reason": "reclaim command failed", "result": result}
    after_snapshot = collect_snapshot()
    after = _task_from_snapshot(after_snapshot, task_id)
    after_task = after or {}
    preserved = all(after_task.get(k) == current.get(k) for k in ("title", "body", "assignee", "workspace_path", "branch_name"))
    verified = bool(after_task and after_task.get("status") in {"ready", "todo"} and after_task.get("claim_lock") is None and after_task.get("worker_pid") is None and preserved and incident.get("recovery_attempts") == 1)
    if verified:
        incident["state"] = "RESOLVED"
        proposal["route_status"] = "CONSUMED"
        proposal["typed_action"] = approved_action
        _append_audit(incident, {"event": "recovery.verified", "proposal_id": proposal["proposal_id"], "approval_id": approval_id, "actual_action": approved_action, "post_action_evidence": after, "verification_result": "claim released; recoverable status restored; unrelated fields preserved; one attempt recorded", "final_incident_state": "RESOLVED"})
        return {"ok": True, "after": after, "approval_id": approval_id, "command": command}
    incident["state"] = "FAILED"
    _append_audit(incident, {"event": "recovery.failed", "proposal_id": proposal["proposal_id"], "approval_id": approval_id, "post_action_evidence": after, "verification_result": "claim release, recoverable status, field-preservation, or attempt-count verification failed", "final_incident_state": "FAILED"})
    incident["state"] = "ESCALATED"
    return {"ok": False, "reason": "post-action verification failed", "after": after}


def evaluate_snapshot(snapshot: dict[str, Any], *, observe: bool = True,
                      path: Optional[Path] = None, submit_proposals: bool = True,
                      execute_approved: bool = False, acs_client: Optional[ACSClient] = None) -> dict[str, Any]:
    findings = detect_findings(snapshot)
    state = persist_findings(findings, path=path, now=snapshot.get("generated_at_epoch"))
    active = [state["incidents"][f["id"]] for f in findings]
    for incident in active:
        incident["automatic_actions"] = []
        incident["verification"] = "not run (observation mode; no automatic mutation enabled)"
    result = {"snapshot": snapshot, "findings": active, "state_path": str(path or state_path()),
              "observation_mode": observe, "recovery_enabled": bool(execute_approved),
              "proposals_generated": []}
    if submit_proposals:
        route_approval_proposals(result, acs_client=acs_client)
        result["proposals_generated"] = [f.get("proposal") for f in active if f.get("proposal")]
    if execute_approved and not observe:
        for incident in active:
            if incident.get("state") == "WAITING_APPROVAL" and incident.get("finding_type") == "STALE_KANBAN_CLAIM":
                execution = execute_approved_stale_claim(incident, snapshot, acs_client=acs_client)
                incident["execution"] = execution
        state = load_state(Path(result["state_path"]))
        for incident in active:
            state.setdefault("incidents", {})[incident["id"]] = incident
        save_state(state, Path(result["state_path"]))
    return result


def recovery_allowed(incident: dict[str, Any]) -> bool:
    """Return whether a future explicitly-defined recovery may run once.

    The MVP has one governed executor (stale-claim reclaim behind an ACS
    approval); keeping this predicate in the policy layer makes the ceiling
    testable and prevents a future caller from using an unbounded retry loop
    accidentally.
    """
    return (
        incident.get("classification") == "AUTO_RECOVERABLE"
        and int(incident.get("recovery_attempts", 0)) < DEFAULT_THRESHOLDS["max_recovery_attempts"]
        and incident.get("state") not in {"RESOLVED", "ESCALATED"}
    )


# ---------------------------------------------------------------------------
# Watchdog: deterministic 15-minute no-agent scheduled observation
# ---------------------------------------------------------------------------

WATCHDOG_JOB_NAME = "hermes-estate-supervisor"
WATCHDOG_SCRIPT_NAME = "hermes-supervisor-watchdog.py"
WATCHDOG_SCHEDULE = "*/15 * * * *"


def watchdog_script_source() -> str:
    """Canonical source of the installed no-agent watchdog script.

    Self-bootstrapping so the deployed copy never drifts from this repo: it
    derives HERMES_HOME from the environment (profiles and isolated test homes
    work), puts the managed checkout on ``sys.path``, then runs the
    observation-only evaluate pass with the configured probe switches. It
    never executes approved recoveries — controlled mutation requires an
    explicit operator invocation with a matching ACS approval.
    """
    return '''#!/usr/bin/env python3
"""Hermes Supervisor no-agent cron watchdog.

Quiet on healthy runs: findings are printed only when they exist, so Hermes
cron's no-agent delivery does not create a heartbeat notification every 15
minutes. Observation-only: this script never passes --execute-approved.
ACS absence remains fail-closed and never becomes approval.

Installed by `hermes supervisor install-watchdog`; edits belong in
hermes_cli/supervisor.py (watchdog_script_source) so reinstalls are stable.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

_HERMES_HOME = Path(os.environ.get("HERMES_HOME") or (Path.home() / ".hermes")).expanduser()
_REPO = _HERMES_HOME / "hermes-agent"
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from hermes_cli.supervisor import (  # noqa: E402
    _acs_client_from_config,
    _load_config,
    collect_snapshot,
    evaluate_snapshot,
    format_report,
)

config = _load_config()
supervisor_config = config.get("supervisor", {}) if isinstance(config.get("supervisor"), dict) else {}
snapshot = collect_snapshot(
    probe_mcp=bool(supervisor_config.get("watchdog_probe_mcp", False)),
    probe_github=bool(supervisor_config.get("watchdog_probe_github", False)),
)
result = evaluate_snapshot(
    snapshot,
    observe=True,
    submit_proposals=True,
    execute_approved=False,
    acs_client=_acs_client_from_config(),
)
if result.get("findings"):
    print(format_report(result))
'''


def watchdog_script_path() -> Path:
    return get_hermes_home().resolve() / "scripts" / WATCHDOG_SCRIPT_NAME


def install_watchdog(*, enable: Optional[bool] = None) -> dict[str, Any]:
    """Deterministically install the Supervisor watchdog.

    Writes (idempotently, atomically) the canonical watchdog script under
    ``$HERMES_HOME/scripts/`` and registers or repairs the 15-minute no-agent
    cron job (schedule ``*/15 * * * *``, local delivery). With ``enable=None``
    an existing job's enabled/paused state is preserved; ``enable=True``/
    ``enable=False`` force it using the same semantics as ``hermes cron
    resume``/``pause``. Returns a summary of what was installed.
    """
    from cron.jobs import (
        compute_next_run,
        create_job,
        load_jobs,
        parse_schedule,
        update_job,
    )

    script_path = watchdog_script_path()
    script_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = script_path.with_name(script_path.name + ".tmp")
    tmp_path.write_text(watchdog_script_source(), encoding="utf-8")
    os.chmod(tmp_path, 0o755)
    os.replace(tmp_path, script_path)

    result: dict[str, Any] = {
        "script_path": str(script_path),
        "job_name": WATCHDOG_JOB_NAME,
        "schedule": WATCHDOG_SCHEDULE,
        "mode": "no-agent",
        "delivery": "local",
        "created": False,
        "repaired": [],
        "enabled": None,
    }

    existing = next(
        (job for job in load_jobs() if str(job.get("name")) == WATCHDOG_JOB_NAME),
        None,
    )
    if existing is None:
        job = create_job(
            prompt=None,
            schedule=WATCHDOG_SCHEDULE,
            name=WATCHDOG_JOB_NAME,
            deliver="local",
            script=WATCHDOG_SCRIPT_NAME,
            no_agent=True,
        )
        result["created"] = True
        effective_enable = True if enable is None else bool(enable)
        if not effective_enable:
            update_job(job["id"], {
                "enabled": False,
                "state": "paused",
                "paused_at": _iso(),
                "paused_reason": "installed paused via install-watchdog(--disable)",
            })
            result["enabled"] = False
        else:
            result["enabled"] = True
        return result

    # Repair drifted canonical fields without touching user-owned ones
    # (model overrides, skills, delivery platform choices, etc.).
    schedule = existing.get("schedule") or {}
    expr = str(schedule.get("expr") or schedule.get("display") or "")
    repairs: dict[str, Any] = {}
    if expr != WATCHDOG_SCHEDULE:
        repairs["schedule"] = WATCHDOG_SCHEDULE
    if existing.get("script") != WATCHDOG_SCRIPT_NAME:
        repairs["script"] = WATCHDOG_SCRIPT_NAME
    if not bool(existing.get("no_agent")):
        repairs["no_agent"] = True
    if repairs:
        update_job(str(existing["id"]), repairs)
        result["repaired"] = sorted(repairs)

    currently_enabled = bool(existing.get("enabled", True))
    if enable is None:
        result["enabled"] = currently_enabled
    elif enable and (not currently_enabled or existing.get("state") == "paused"):
        parsed = parse_schedule(WATCHDOG_SCHEDULE)
        update_job(str(existing["id"]), {
            "enabled": True,
            "state": "scheduled",
            "paused_at": None,
            "paused_reason": None,
            "next_run_at": compute_next_run(parsed),
        })
        result["enabled"] = True
    elif enable is False and currently_enabled:
        update_job(str(existing["id"]), {
            "enabled": False,
            "state": "paused",
            "paused_at": _iso(),
            "paused_reason": "paused via install-watchdog(--disable)",
        })
        result["enabled"] = False
    else:
        result["enabled"] = currently_enabled
    return result


def format_report(result: dict[str, Any]) -> str:
    findings = result.get("findings") or []
    if not findings:
        return "Supervisor Health\n\nNo active findings. Observation complete; no automatic actions taken."
    lines = ["SUPERVISOR FINDINGS", ""]
    for item in findings:
        execution = item.get("execution")
        if execution is not None:
            action_line = f"Automatic actions taken: stale-claim recovery ok={bool(execution.get('ok'))}"
            verification = f"Verification: gated recovery outcome={execution.get('reason') or ('verified' if execution.get('ok') else 'failed')}"
        else:
            action_line = "Automatic actions taken: none"
            verification = "Verification: observation only; no mutation executed"
        lines.extend([
            f"Severity: {str(item.get('severity', 'warning')).upper()}",
            f"Classification: {item.get('classification')}",
            f"Finding type: {item.get('finding_type')}",
            f"Resource: {item.get('resource')}",
            f"Finding ID: {item.get('id')}",
            f"Problem: {item.get('problem')}",
            f"Evidence: {json.dumps(item.get('evidence') or {}, sort_keys=True, default=str)}",
            action_line,
            verification,
            "Recommended next action: review evidence and use the supported Hermes/ACS path",
            "",
        ])
    counts = {c: sum(1 for f in findings if f.get("classification") == c) for c in CLASSIFICATIONS}
    lines.append(" / ".join(f"{k}: {v}" for k, v in counts.items()))
    return "\n".join(lines)


def supervisor_command(args) -> int:
    action = getattr(args, "supervisor_action", None) or "evaluate"
    if action == "install-watchdog":
        enable: Optional[bool] = None
        if getattr(args, "watchdog_enable", False):
            enable = True
        elif getattr(args, "watchdog_disable", False):
            enable = False
        print(json.dumps(install_watchdog(enable=enable), indent=2, sort_keys=True))
        return 0
    if action == "collect":
        snapshot = collect_snapshot(probe_mcp=bool(getattr(args, "probe_mcp", False)),
                                     repositories=getattr(args, "repository", None),
                                     probe_github=bool(getattr(args, "probe_github", False)))
        print(json.dumps(snapshot, indent=2, sort_keys=True, default=str))
        return 0
    if action == "status":
        state = load_state()
        active = [v for v in state.get("incidents", {}).values() if v.get("state") != "RESOLVED"]
        print(json.dumps({"state_path": str(state_path()), "active_incidents": active,
                          "last_run_at": state.get("last_run_at")}, indent=2, sort_keys=True))
        return 0
    snapshot = collect_snapshot(probe_mcp=bool(getattr(args, "probe_mcp", False)),
                                repositories=getattr(args, "repository", None),
                                probe_github=bool(getattr(args, "probe_github", False)))
    execute_approved = bool(getattr(args, "execute_approved", False))
    result = evaluate_snapshot(
        snapshot,
        observe=not execute_approved,
        execute_approved=execute_approved,
        submit_proposals=not bool(getattr(args, "no_submit_proposals", False)),
        acs_client=_acs_client_from_config(),
    )
    if getattr(args, "json", False):
        print(json.dumps(result, indent=2, sort_keys=True, default=str))
    else:
        print(format_report(result))
    return 0
