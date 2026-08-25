import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from hermes_cli.supervisor import (
    RECOVERY_POLICIES,
    detect_findings,
    evaluate_snapshot,
    load_state,
    persist_findings,
    recovery_allowed,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def base_snapshot():
    return {
        "generated_at": "2026-01-01T00:00:00+00:00",
        "generated_at_epoch": 1767225600,
        "thresholds": {
            "heartbeat_stale_seconds": 900,
            "running_stale_seconds": 1800,
            "review_stale_seconds": 86400,
            "ready_stale_seconds": 86400,
            "max_recovery_attempts": 1,
        },
        "gateway": {"service": "gateway", "healthy": True},
        "cron": [],
        "kanban": {"boards": [], "tasks": [], "agents": []},
        "worktrees": [],
        "mcp": [],
    }


def test_healthy_snapshot_produces_no_incident(tmp_path):
    result = evaluate_snapshot(base_snapshot(), path=tmp_path / "state.json")
    assert result["findings"] == []
    assert result["recovery_enabled"] is False


def test_stale_heartbeat_and_running_task_are_detected():
    snapshot = base_snapshot()
    snapshot["kanban"]["tasks"] = [{
        "id": "t-1", "title": "worker", "status": "running", "assignee": "dev",
        "age_seconds": 3600, "heartbeat_age_seconds": 1200,
        "consecutive_failures": 0, "current_run_id": 4, "worker_pid": 99,
    }]
    findings = detect_findings(snapshot)
    kinds = {item["finding_type"] for item in findings}
    assert {"STALE_KANBAN_CLAIM"} <= kinds
    assert all(item["classification"] == "APPROVAL_REQUIRED" for item in findings)


def test_repeated_task_failure_is_jace_required():
    snapshot = base_snapshot()
    snapshot["kanban"]["tasks"] = [{
        "id": "t-2", "title": "broken", "status": "todo", "assignee": "dev",
        "consecutive_failures": 3, "last_failure_error": "timeout",
        "age_seconds": 10,
    }]
    findings = detect_findings(snapshot)
    assert findings[0]["finding_type"] == "REPEATED_TASK_FAILURE"
    assert findings[0]["classification"] == "JACE_REQUIRED"


def test_cron_consecutive_failure_and_drift():
    snapshot = base_snapshot()
    snapshot["cron"] = [{
        "id": "job-1", "name": "heartbeat", "drift": True,
        "consecutive_failures": 8, "configured_provider": "old",
        "configured_model": "old-model", "current_provider": "new",
        "current_model": "new-model", "inference_call_made": False,
        "last_error": "drift_skip:silent",
    }]
    findings = detect_findings(snapshot)
    assert len(findings) == 1
    assert findings[0]["finding_type"] == "CRON_INFERENCE_DRIFT"
    assert findings[0]["classification"] == "JACE_REQUIRED"
    assert findings[0]["evidence"]["inference_call_made"] is False


def test_duplicate_finding_suppression_and_resolution(tmp_path):
    path = tmp_path / "state.json"
    snapshot = base_snapshot()
    snapshot["gateway"] = {"service": "gateway", "healthy": False}
    first = evaluate_snapshot(snapshot, path=path)
    second = evaluate_snapshot(snapshot, path=path)
    assert first["findings"][0]["observations"] == 1
    assert second["findings"][0]["observations"] == 2
    healthy = evaluate_snapshot(base_snapshot(), path=path)
    assert healthy["findings"] == []
    assert load_state(path)["incidents"][first["findings"][0]["id"]]["state"] == "RESOLVED"


def test_policy_has_bounded_recovery_and_fail_closed_authority():
    assert RECOVERY_POLICIES["READ_ONLY_HEALTH_PROBE"] == "AUTO_RECOVERABLE"
    assert RECOVERY_POLICIES["CRON_INFERENCE_DRIFT"] == "JACE_REQUIRED"
    assert RECOVERY_POLICIES["PRUNABLE_WORKTREE"] == "APPROVAL_REQUIRED"
    incident = {"classification": "AUTO_RECOVERABLE", "recovery_attempts": 0, "state": "DETECTED"}
    assert recovery_allowed(incident) is True
    incident["recovery_attempts"] = 1
    assert recovery_allowed(incident) is False


def test_dirty_prunable_worktree_never_auto_recovers():
    snapshot = base_snapshot()
    snapshot["worktrees"] = [{
        "repo": "/repo", "path": "/repo-wt", "branch": "feature",
        "prunable": "missing directory", "dirty": True,
    }]
    findings = detect_findings(snapshot)
    assert findings[0]["finding_type"] == "PRUNABLE_WORKTREE"
    assert findings[0]["classification"] == "APPROVAL_REQUIRED"


def stale_claim_snapshot():
    snapshot = base_snapshot()
    snapshot["kanban"]["tasks"] = [{
        "id": "t-stale", "title": "stale claim", "status": "running", "assignee": "dev",
        "age_seconds": 3600, "heartbeat_age_seconds": 1800, "current_run_id": 7,
        "worker_pid": None, "claim_lock": "claim-7", "claim_expires": 1,
        "last_heartbeat_at": 1, "title": "stale claim", "body": "body",
        "branch_name": "feature/stale", "workspace_path": "/repo/wt-stale",
        "runs": [{"id": 7, "status": "failed", "worker_pid": None}],
        "consecutive_failures": 0,
    }]
    return snapshot


class FakeACS:
    def __init__(self, approved=True):
        self.approved = approved
        self.created = []

    def create_proposal(self, proposal):
        self.created.append(proposal)
        return {"work_item_id": "acs-wi-1", "status": "needs_approval"}

    def verify_approved_proposal(self, proposal):
        if not self.approved:
            from hermes_cli.supervisor import ACSUnavailable
            raise ACSUnavailable("proposal is not approved")
        from hermes_cli.supervisor import _approval_identity
        return {
            "id": "acs-wi-1", "status": "approved",
            "_supervisor_approval_id": _approval_identity("acs-wi-1", proposal["action_hash"]),
        }


def test_approval_required_generates_structured_acs_proposal(tmp_path):
    from hermes_cli.supervisor import evaluate_snapshot

    result = evaluate_snapshot(stale_claim_snapshot(), path=tmp_path / "state.json", acs_client=FakeACS())
    proposal = result["findings"][0]["proposal"]
    assert proposal["proposal_id"].startswith("sup-prop-")
    assert proposal["finding_type"] == "STALE_KANBAN_CLAIM"
    assert proposal["typed_action"] == {
        "kind": "ReclaimStaleClaim",
        "finding_id": proposal["finding_id"],
        "task_id": "t-stale",
        "run_id": 7,
        "proposal_id": proposal["proposal_id"],
        "approval_id": "pending",
    }
    assert proposal["exact_action"].split()[:4] == ["hermes", "kanban", "reclaim", "t-stale"]
    assert proposal["route_status"] == "SUBMITTED"


def test_jace_required_does_not_generate_executable_approval(tmp_path):
    from hermes_cli.supervisor import evaluate_snapshot

    snapshot = base_snapshot()
    snapshot["cron"] = [{"id": "drift", "drift": True, "consecutive_failures": 2,
                         "previous_provider": "old", "previous_model": "old-model",
                         "current_provider": "new", "current_model": "new-model",
                         "inference_call_made": False, "last_error": "drift_skip:silent"}]
    result = evaluate_snapshot(snapshot, path=tmp_path / "state.json", acs_client=FakeACS())
    assert result["findings"][0]["classification"] == "JACE_REQUIRED"
    assert "proposal" not in result["findings"][0]


def test_unreachable_acs_fails_closed_and_never_implies_approval(tmp_path):
    from hermes_cli.supervisor import evaluate_snapshot

    result = evaluate_snapshot(stale_claim_snapshot(), path=tmp_path / "state.json", acs_client=None)
    proposal = result["findings"][0]["proposal"]
    assert proposal["route_status"] == "ACS_UNAVAILABLE"
    assert result["findings"][0]["state"] == "WAITING_APPROVAL"


def test_valid_stale_claim_is_reclaimed_and_verified(monkeypatch):
    import hermes_cli.supervisor as supervisor

    before = stale_claim_snapshot()
    after = stale_claim_snapshot()
    after["kanban"]["tasks"][0].update({"status": "todo", "claim_lock": None, "claim_expires": None})
    finding = supervisor.detect_findings(before)[0]
    finding["recovery_attempts"] = 0
    finding["proposal"] = supervisor.build_proposal(finding, run_id="run-1")
    finding["proposal"].update({"route_status": "SUBMITTED", "acs_work_item_id": "acs-wi-1"})
    snapshots = iter((before, after))
    monkeypatch.setattr(supervisor, "collect_snapshot", lambda **_: next(snapshots))
    calls = []

    def runner(argv, **kwargs):
        calls.append((argv, kwargs))
        return {"ok": True, "returncode": 0, "stdout": "", "stderr": ""}

    result = supervisor.execute_approved_stale_claim(finding, before, acs_client=FakeACS(), runner=runner)
    assert result["ok"] is True
    assert finding["state"] == "RESOLVED"
    assert finding["proposal"]["route_status"] == "CONSUMED"
    assert calls[0][0][0:4] == ["hermes", "kanban", "reclaim", "t-stale"]


def test_fresh_heartbeat_live_worker_state_change_and_replay_block(monkeypatch):
    import hermes_cli.supervisor as supervisor

    before = stale_claim_snapshot()
    finding = supervisor.detect_findings(before)[0]
    finding["proposal"] = supervisor.build_proposal(finding, run_id="run-1")
    finding["proposal"].update({"route_status": "SUBMITTED", "acs_work_item_id": "acs-wi-1"})
    fresh = stale_claim_snapshot()
    fresh["kanban"]["tasks"][0]["heartbeat_age_seconds"] = 1
    assert supervisor.execute_approved_stale_claim(finding, fresh, acs_client=FakeACS())["ok"] is False
    live = stale_claim_snapshot()
    live["kanban"]["tasks"][0]["worker_pid"] = 1
    assert supervisor.execute_approved_stale_claim(finding, live, acs_client=FakeACS())["ok"] is False
    changed = stale_claim_snapshot()
    changed["kanban"]["tasks"][0]["current_run_id"] = 99
    assert supervisor.execute_approved_stale_claim(finding, changed, acs_client=FakeACS())["ok"] is False
    finding["recovery_attempts"] = 1
    assert supervisor.execute_approved_stale_claim(finding, before, acs_client=FakeACS())["ok"] is False


def test_failed_recovery_escalates_and_mismatched_approval_blocks(monkeypatch):
    import hermes_cli.supervisor as supervisor

    before = stale_claim_snapshot()
    finding = supervisor.detect_findings(before)[0]
    finding["proposal"] = supervisor.build_proposal(finding, run_id="run-1")
    finding["proposal"].update({"route_status": "SUBMITTED", "acs_work_item_id": "acs-wi-1"})
    failed = supervisor.execute_approved_stale_claim(
        finding, before, acs_client=FakeACS(),
        runner=lambda *args, **kwargs: {"ok": False, "returncode": 1, "stderr": "failed"},
    )
    assert failed["ok"] is False
    assert finding["state"] == "ESCALATED"
    finding2 = supervisor.detect_findings(before)[0]
    finding2["proposal"] = supervisor.build_proposal(finding2, run_id="run-1")
    finding2["proposal"].update({"route_status": "SUBMITTED", "acs_work_item_id": "acs-wi-1"})
    assert supervisor.execute_approved_stale_claim(finding2, before, acs_client=FakeACS(approved=False))["ok"] is False


def test_exact_and_ambiguous_correlations_are_recorded_without_mutation():
    import hermes_cli.supervisor as supervisor

    kanban = {"tasks": [{"id": "t1", "workspace_path": "/repo/wt", "branch_name": "feature/x", "status": "running"},
                         {"id": "t2", "workspace_path": "/repo/wt2", "branch_name": "feature/x", "status": "running"}]}
    relations = supervisor._correlations(kanban, [{"path": "/repo/wt", "branch": "feature/x", "repo": "/repo"}])
    assert any(r["kind"] == "task_worktree" and r["confidence"] == 1.0 for r in relations)
    assert any(r["kind"] == "ambiguous_task_branch" for r in relations)
    snapshot = base_snapshot()
    snapshot["correlations"] = relations
    findings = supervisor.detect_findings(snapshot)
    assert any(f["finding_type"] == "DUPLICATE_WORKTREE_OWNERSHIP" and f["classification"] == "JACE_REQUIRED" for f in findings)


def test_acs_expired_and_action_mismatch_fail_closed():
    from hermes_cli.supervisor import ACSClient, ACSUnavailable, _proposal_reclaim_argv, build_proposal

    finding = detect_findings(stale_claim_snapshot())[0]
    proposal = build_proposal(finding, run_id="run-1")
    proposal["acs_work_item_id"] = "acs-wi-1"
    typed = proposal["typed_action"]
    action = {
        "kind": "shell", "description": proposal["exact_action"],
        "params": {
            "command": _proposal_reclaim_argv(typed), "cwd": proposal["execution_cwd"],
            "write": True, "network": False, "destructive": False,
            "supervisor_binding": {
                "finding_id": typed["finding_id"], "task_id": typed["task_id"],
                "run_id": typed["run_id"], "proposal_id": typed["proposal_id"],
                "approval_id": typed["approval_id"], "action_type": typed["kind"], "expiry": proposal["expiry"],
            },
        },
    }
    item = {"id": "acs-wi-1", "status": "approved", "updatedAt": "2000-01-01T00:00:00+00:00",
            "requester": "agent", "risk": "medium", "target": {"cwd": proposal["execution_cwd"]},
            "requestedActions": [action]}

    class Response:
        def __enter__(self): return self
        def __exit__(self, *args): return False
        def read(self, _limit): return json.dumps({"workItem": item}).encode()

    client = ACSClient("http://acs", "token", opener=lambda *args, **kwargs: Response())
    with pytest.raises(ACSUnavailable, match="expired"):
        client.verify_approved_proposal(proposal)
    item["updatedAt"] = "2099-01-01T00:00:00+00:00"
    item["requestedActions"][0]["params"]["command"] = ["hermes", "kanban", "reclaim", "wrong"]
    with pytest.raises(ACSUnavailable, match="typed reclaim"):
        client.verify_approved_proposal(proposal)


def test_mcp_probe_preserves_evidence_for_empty_exception(monkeypatch):
    import hermes_cli.mcp_config as mcp_config
    from hermes_cli.supervisor import _mcp

    def raise_empty(*args, **kwargs):
        raise RuntimeError()

    monkeypatch.setattr(mcp_config, "_probe_single_server", raise_empty)
    result = _mcp({"mcp_servers": {"fixture": {"command": "fixture"}}}, probe=True)
    assert result == [{
        "name": "fixture",
        "enabled": True,
        "transport": "stdio",
        "health": "unhealthy",
        "error": "RuntimeError",
        "auth_failure": False,
    }]


def test_agent_process_collection_is_sanitized(monkeypatch, tmp_path):
    import hermes_cli.supervisor as supervisor

    (tmp_path / "processes.json").write_text(json.dumps([{
        "session_id": "sid-1",
        "pid": 0,
        "command": "secret prompt must not appear",
        "cwd": "/repo",
        "task_id": "default",
        "session_key": "key-1",
        "started_at": 123,
        "systemd_unit": "",
        "parent_session_id": "",
    }]), encoding="utf-8")
    monkeypatch.setattr(supervisor, "get_hermes_home", lambda: tmp_path)
    result = supervisor._agent_processes()
    assert result == [{
        "session_id": "sid-1",
        "pid": 0,
        "pid_alive": False,
        "cwd": "/repo",
        "task_id": "default",
        "session_key": "key-1",
        "started_at": 123,
        "systemd_unit": "",
        "parent_session_id": "",
    }]
    assert all("command" not in item for item in result)


def test_failed_github_check_is_validation_failure():
    from hermes_cli.supervisor import detect_findings

    snapshot = base_snapshot()
    snapshot["correlations"] = [{
        "kind": "branch_pr",
        "branch": "feature/broken",
        "confidence": 1.0,
        "pr": {
            "number": 42,
            "state": "OPEN",
            "url": "https://github.com/example/repo/pull/42",
            "headRefName": "feature/broken",
            "checks": [{
                "name": "unit-tests",
                "state": "FAILURE",
                "bucket": "fail",
                "workflow": "CI",
                "link": "https://github.com/example/repo/actions/runs/42",
            }],
        },
    }]
    findings = detect_findings(snapshot)
    assert len(findings) == 1
    assert findings[0]["finding_type"] == "VALIDATION_FAILURE"
    assert findings[0]["classification"] == "JACE_REQUIRED"
    assert findings[0]["evidence"]["failed_checks"][0]["name"] == "unit-tests"


# ---------------------------------------------------------------------------
# Real-path integration coverage.
#
# These tests exercise the real CLI entry point, the deterministic collector,
# the on-disk Supervisor state file, and the installed watchdog script against
# an isolated temporary HERMES_HOME. No mocks for the boundaries under test;
# nothing writes to the developer's real ~/.hermes.
# ---------------------------------------------------------------------------


def _isolated_home(tmp_path: Path) -> Path:
    home = tmp_path / "hermes-home"
    home.mkdir(parents=True, exist_ok=True)
    return home


def _run_cli(args, home: Path, extra_env=None):
    env = dict(os.environ)
    env["HERMES_HOME"] = str(home)
    env.pop("ACS_GATEWAY_TOKEN", None)
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, "-m", "hermes_cli.main", *args],
        cwd=REPO_ROOT, env=env, capture_output=True, text=True, timeout=180,
    )


def _run_watchdog(home: Path, extra_env=None):
    script = home / "scripts" / "hermes-supervisor-watchdog.py"
    env = dict(os.environ)
    env["HERMES_HOME"] = str(home)
    env.pop("ACS_GATEWAY_TOKEN", None)
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, str(script)],
        cwd=REPO_ROOT, env=env, capture_output=True, text=True, timeout=180,
    )


def test_cli_status_reports_state_under_temp_hermes_home(tmp_path):
    """CLI -> real argparse/main dispatch -> JSON status scoped to temp HOME."""
    home = _isolated_home(tmp_path)
    proc = _run_cli(["supervisor", "status", "--json"], home)
    assert proc.returncode == 0, proc.stderr[-2000:]
    payload = json.loads(proc.stdout)
    assert payload["state_path"] == str(home / "supervisor" / "state.json")
    assert payload["active_incidents"] == []


def test_cli_evaluate_persists_incident_real_path(monkeypatch, tmp_path):
    """Real imports + real state_path() resolution under the isolated HOME."""
    home = _isolated_home(tmp_path)
    monkeypatch.setenv("HERMES_HOME", str(home))
    from hermes_constants import get_hermes_home

    snapshot = base_snapshot()
    snapshot["gateway"] = {"service": "gateway", "healthy": False}
    result = evaluate_snapshot(snapshot)  # no path: must resolve $HERMES_HOME
    expected = get_hermes_home().resolve() / "supervisor" / "state.json"
    assert result["state_path"] == str(expected)
    assert expected.is_file()
    persisted = json.loads(expected.read_text(encoding="utf-8"))
    active = [i for i in persisted["incidents"].values() if i["state"] != "RESOLVED"]
    assert any(i["finding_type"] == "GATEWAY_UNHEALTHY" for i in active)


def test_install_watchdog_registers_script_and_15_minute_no_agent_job(tmp_path):
    home = _isolated_home(tmp_path)
    # Drive the installer through the real CLI boundary (subprocess), then
    # assert purely on produced artifacts.
    proc = _run_cli(["supervisor", "install-watchdog"], home)
    assert proc.returncode == 0, proc.stderr[-2000:]
    summary = json.loads(proc.stdout)
    assert summary["job_name"] == "hermes-estate-supervisor"
    assert summary["schedule"] == "*/15 * * * *"
    assert summary["mode"] == "no-agent"

    script = home / "scripts" / "hermes-supervisor-watchdog.py"
    assert script.is_file()
    mode = script.stat().st_mode
    assert stat.S_IMODE(mode) & stat.S_IXUSR, "installed watchdog must be executable"

    jobs = json.loads((home / "cron" / "jobs.json").read_text(encoding="utf-8"))
    jobs = jobs.get("jobs", jobs) if isinstance(jobs, dict) else jobs
    matches = [j for j in jobs if j.get("name") == "hermes-estate-supervisor"]
    assert len(matches) == 1
    job = matches[0]
    assert job["schedule"]["expr"] == "*/15 * * * *"
    assert job.get("no_agent") is True
    assert job.get("script") == "hermes-supervisor-watchdog.py"


def test_install_watchdog_is_idempotent_and_repairs_drifted_schedule(tmp_path):
    home = _isolated_home(tmp_path)
    first = json.loads(_run_cli(["supervisor", "install-watchdog"], home).stdout)
    assert first["created"] is True

    second = json.loads(_run_cli(["supervisor", "install-watchdog"], home).stdout)
    assert second["created"] is False
    assert second["repaired"] == []

    jobs_path = home / "cron" / "jobs.json"
    payload = json.loads(jobs_path.read_text(encoding="utf-8"))
    jobs = payload.get("jobs", payload) if isinstance(payload, dict) else payload
    assert sum(1 for j in jobs if j.get("name") == "hermes-estate-supervisor") == 1

    # Drift the schedule; a reinstall repairs it back to the canonical cadence.
    job = next(j for j in jobs if j.get("name") == "hermes-estate-supervisor")
    job["schedule"]["expr"] = "*/5 * * * *"
    job["schedule"]["display"] = "*/5 * * * *"
    jobs_path.write_text(json.dumps({"jobs": jobs} if isinstance(payload, dict) else jobs))

    third = json.loads(_run_cli(["supervisor", "install-watchdog"], home).stdout)
    assert "schedule" in third["repaired"]
    payload = json.loads(jobs_path.read_text(encoding="utf-8"))
    jobs = payload.get("jobs", payload) if isinstance(payload, dict) else payload
    job = next(j for j in jobs if j.get("name") == "hermes-estate-supervisor")
    assert job["schedule"]["expr"] == "*/15 * * * *"


def test_install_watchdog_preserves_existing_enabled_state_by_default(tmp_path):
    home = _isolated_home(tmp_path)
    _run_cli(["supervisor", "install-watchdog"], home)

    jobs_path = home / "cron" / "jobs.json"
    payload = json.loads(jobs_path.read_text(encoding="utf-8"))
    jobs = payload.get("jobs", payload) if isinstance(payload, dict) else payload
    job = next(j for j in jobs if j.get("name") == "hermes-estate-supervisor")
    job["enabled"] = False
    job["state"] = "paused"
    jobs_path.write_text(json.dumps({"jobs": jobs} if isinstance(payload, dict) else jobs))

    after = json.loads(_run_cli(["supervisor", "install-watchdog"], home).stdout)
    assert after["enabled"] is False, "default reinstall must not silently enable a paused job"

    enabled = json.loads(_run_cli(["supervisor", "install-watchdog", "--enable"], home).stdout)
    assert enabled["enabled"] is True
    payload = json.loads(jobs_path.read_text(encoding="utf-8"))
    jobs = payload.get("jobs", payload) if isinstance(payload, dict) else payload
    job = next(j for j in jobs if j.get("name") == "hermes-estate-supervisor")
    assert job["enabled"] is True and job.get("state") != "paused"


def test_installed_watchdog_executes_quiet_on_healthy_estate(tmp_path):
    home = _isolated_home(tmp_path)
    _run_cli(["supervisor", "install-watchdog"], home)
    proc = _run_watchdog(home)
    assert proc.returncode == 0, proc.stderr[-2000:]
    assert proc.stdout == "", "healthy estate must stay quiet (no cron heartbeat spam)"
    state_file = home / "supervisor" / "state.json"
    assert state_file.is_file(), "watchdog run must persist its observation pass"
    state = json.loads(state_file.read_text(encoding="utf-8"))
    assert state.get("last_run_at")
    assert state.get("incidents") == {}


def test_installed_watchdog_reports_findings_but_never_executes_recovery(tmp_path):
    home = _isolated_home(tmp_path)
    _run_cli(["supervisor", "install-watchdog"], home)
    # Break PATH so the gateway probe cannot resolve systemctl: the collector
    # then reports the gateway as not-active and the detector fires
    # GATEWAY_UNHEALTHY deterministically — no mocking of supervisor internals.
    proc = _run_watchdog(home, extra_env={"PATH": "/nonexistent"})
    assert proc.returncode == 0, proc.stderr[-2000:]
    assert "GATEWAY_UNHEALTHY" in proc.stdout, "findings must be reported, not swallowed"

    state = json.loads((home / "supervisor" / "state.json").read_text(encoding="utf-8"))
    incidents = state.get("incidents") or {}
    assert incidents, "unhealthy finding must persist"
    for incident in incidents.values():
        assert int(incident.get("recovery_attempts", 0)) == 0
        for event in incident.get("audit") or []:
            assert event.get("event") != "recovery.started"
            assert event.get("event") != "recovery.verified"


def test_supervisor_config_keys_round_trip_through_real_loader(tmp_path):
    home = _isolated_home(tmp_path)
    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setenv("HERMES_HOME", str(home))
    try:
        import yaml

        from hermes_cli.config import load_config

        config = load_config()
        section = config.get("supervisor")
        assert isinstance(section, dict), "supervisor section must be registered in DEFAULT_CONFIG"
        assert section["watchdog_probe_mcp"] is False
        assert section["watchdog_probe_github"] is False
        assert section["heartbeat_stale_seconds"] == 900

        (home / "config.yaml").write_text(
            yaml.safe_dump({
                "supervisor": {
                    "watchdog_probe_mcp": True,
                    "heartbeat_stale_seconds": 1234,
                    "repositories": ["/srv/repo-a"],
                }
            }),
            encoding="utf-8",
        )
        overridden = load_config()
        assert overridden["supervisor"]["watchdog_probe_mcp"] is True
        assert overridden["supervisor"]["watchdog_probe_github"] is False, "unset sibling keeps default"
        assert overridden["supervisor"]["heartbeat_stale_seconds"] == 1234
        assert overridden["supervisor"]["repositories"] == ["/srv/repo-a"]
    finally:
        monkeypatch.undo()


def test_supervisor_help_distinguishes_observation_from_gated_mutation(capsys):
    import argparse

    from hermes_cli.subcommands.supervisor import build_supervisor_parser

    root = argparse.ArgumentParser()
    sub = root.add_subparsers(dest="command")
    build_supervisor_parser(sub, cmd_supervisor=lambda args: 0)

    with pytest.raises(SystemExit):
        root.parse_args(["supervisor", "--help"])
    top_help = " ".join(capsys.readouterr().out.split())
    assert "never mutates" in top_help
    assert "gated mutation" in top_help.lower()
    assert "no estate mutation or ACS bypass is available" not in top_help

    with pytest.raises(SystemExit):
        root.parse_args(["supervisor", "evaluate", "--help"])
    eval_help = " ".join(capsys.readouterr().out.split())
    assert "--observe" in eval_help
    assert "GATED MUTATION" in eval_help
