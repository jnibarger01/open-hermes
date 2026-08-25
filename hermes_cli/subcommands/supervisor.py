"""Parser for the read-first Hermes estate Supervisor."""
from __future__ import annotations
from typing import Callable


def build_supervisor_parser(subparsers, *, cmd_supervisor: Callable) -> None:
    parser = subparsers.add_parser(
        "supervisor",
        help="Observe and classify Hermes estate health",
        description=(
            "Deterministic estate collection plus fail-closed Supervisor "
            "classification. Observation is the default and never mutates "
            "estate state; the single gated mutation is stale-claim recovery "
            "(`evaluate --execute-approved`), which runs only with a matching, "
            "currently-approved, unexpired ACS work item."
        ),
    )
    sub = parser.add_subparsers(dest="supervisor_action")
    collect = sub.add_parser("collect", help="Collect a deterministic JSON health snapshot")
    collect.add_argument("--json", action="store_true", default=True, help="Emit JSON (default)")
    collect.add_argument("--probe-mcp", action="store_true", help="Run bounded MCP capability probes")
    collect.add_argument("--probe-github", action="store_true", help="Run bounded exact-branch GitHub PR probes via gh")
    collect.add_argument("--repository", action="append", help="Repository root to inspect; repeatable")
    evaluate = sub.add_parser("evaluate", help="Collect, detect, persist, and report findings")
    evaluate.add_argument("--json", action="store_true", help="Emit the full machine-readable result")
    evaluate.add_argument(
        "--observe", action="store_true", default=True,
        help="Observe only (default): classify, persist incidents, route ACS proposals; no estate mutation",
    )
    evaluate.add_argument(
        "--execute-approved", action="store_true",
        help=(
            "GATED MUTATION (not observation): execute exactly one matching "
            "stale-claim reclaim; requires a currently-approved, unexpired ACS work item"
        ),
    )
    evaluate.add_argument("--no-submit-proposals", action="store_true", help="Do not route approval proposals to ACS")
    evaluate.add_argument("--probe-mcp", action="store_true", help="Run bounded MCP capability probes")
    evaluate.add_argument("--probe-github", action="store_true", help="Run bounded exact-branch GitHub PR probes via gh")
    evaluate.add_argument("--repository", action="append", help="Repository root to inspect; repeatable")
    status = sub.add_parser("status", help="Show persisted active incidents")
    status.add_argument("--json", action="store_true", default=True, help="Emit JSON (default)")
    watchdog = sub.add_parser(
        "install-watchdog",
        help="Install the 15-minute no-agent observation watchdog script + cron job",
    )
    watchdog_group = watchdog.add_mutually_exclusive_group()
    watchdog_group.add_argument("--enable", dest="watchdog_enable", action="store_true", help="Force the scheduled job enabled")
    watchdog_group.add_argument("--disable", dest="watchdog_disable", action="store_true", help="Force the scheduled job paused")
    parser.set_defaults(func=cmd_supervisor)
