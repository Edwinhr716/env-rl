# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Command-line interface ``ate-env-fleet`` (FL-75 to FL-77)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

import grpc

from .client import DEFAULT_ATESPACE, Client
from .config import FLEET_OWNER_LABEL, FLEET_RUN_ID_LABEL, ValidationError
from .errors import (
    EnvError,
    FailedPreconditionError,
    PermissionDeniedError,
    PreflightError,
    RpcError,
)
from .reap import (
    _list_all_pages,
    _require_labels_feature,
    reap_by_label,
    reap_orphans,
    verify_by_label,
)
from .types import ReapReport, TeardownReport

__all__ = ["main"]


def _validate_auth_token(token: str, source: str) -> str:
    if any(not (0x21 <= ord(ch) <= 0x7E) for ch in token):
        raise ValueError(
            f"{source} must contain only printable ASCII characters (0x21-0x7e) with no whitespace"
        )
    return token


def _resolve_auth_token(auth_token_file: str | None) -> str | None:
    if auth_token_file is None:
        env_token = os.environ.get("SUBSTRATE_ENV_AUTH_TOKEN")
        if env_token is None:
            return None
        stripped = env_token.strip()
        if not stripped:
            return None
        return _validate_auth_token(stripped, "SUBSTRATE_ENV_AUTH_TOKEN")
    try:
        with open(auth_token_file, encoding="utf-8") as f:
            token = f.read().strip()
    except (OSError, UnicodeDecodeError) as e:
        raise ValueError(f"reading --auth-token-file {auth_token_file!r}: {e}") from e
    if not token:
        raise ValueError(f"--auth-token-file {auth_token_file!r} is empty")
    return _validate_auth_token(token, f"--auth-token-file {auth_token_file!r}")


def _validate_target_and_atespace(endpoint: str, atespace: str) -> None:
    if not isinstance(endpoint, str) or not endpoint.strip():
        raise ValidationError(f"endpoint must be a non-empty str, got {endpoint!r}")
    if not isinstance(atespace, str) or not atespace.strip():
        raise ValidationError(f"atespace must be a non-empty str, got {atespace!r}")


def _escape_tsv_field(value: str) -> str:
    return (
        value.replace("\\", "\\\\")
        .replace("\t", "\\t")
        .replace("\r", "\\r")
        .replace("\n", "\\n")
    )


def _reap_report_to_dict(report: ReapReport) -> dict[str, Any]:
    return {
        "matched": list(report.matched),
        "deleted": list(report.deleted),
        "already_gone": list(report.already_gone),
        "failed": dict(report.failed),
        "dry_run": report.dry_run,
        "ok": report.ok,
    }


def _teardown_report_to_dict(report: TeardownReport) -> dict[str, Any]:
    return {
        "checked": report.checked,
        "surviving": list(report.surviving),
        "by_status": {status.name: count for status, count in report.by_status.items()},
        "clean": report.clean,
    }


def _print_reap_report(report: ReapReport, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(_reap_report_to_dict(report)))
        return
    prefix = "dry-run " if report.dry_run else ""
    print(
        f"{prefix}matched={len(report.matched)} deleted={len(report.deleted)} "
        f"already_gone={len(report.already_gone)} failed={len(report.failed)}"
    )
    if report.dry_run:
        for env_id in report.matched:
            print(f"  {env_id}")
    for env_id, err in report.failed.items():
        print(f"  failed {env_id}: {err}", file=sys.stderr)


def _print_verify_report(report: TeardownReport, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(_teardown_report_to_dict(report)))
        return
    if report.clean:
        print("clean: 0 surviving environments")
        return
    counts = ", ".join(
        f"{status.name}={count}" for status, count in report.by_status.items()
    )
    print(f"surviving={len(report.surviving)} ({counts}): {', '.join(report.surviving)}")


async def _check_async(
    endpoint: str, atespace: str, auth_token: str | None
) -> dict[str, Any]:
    _validate_target_and_atespace(endpoint, atespace)
    client = Client(endpoint, auth_token=auth_token)
    labels_supported: bool | None = None
    list_allowed: bool | None = None
    list_atespace_missing = False
    errors: list[str] = []
    try:
        try:
            info = await client.server_info()
            labels_supported = "labels" in info.features
        except RpcError as e:
            if e.code == grpc.StatusCode.UNIMPLEMENTED:
                labels_supported = False
            else:
                errors.append(f"GetServerInfo failed: {e}")
        except Exception as e:
            errors.append(f"GetServerInfo failed: {e}")

        try:
            await client.list_environments(
                atespace=atespace,
                label_selector={FLEET_RUN_ID_LABEL: "__ate_env_fleet_check__"},
                page_size=1,
            )
            list_allowed = True
        except PermissionDeniedError as e:
            list_allowed = False
            if "list-environments-atespaces" in str(e):
                list_atespace_missing = True
            else:
                errors.append(f"ListEnvironments failed: {e}")
        except FailedPreconditionError:
            # Server has store disabled and allowed the atespace; deduplicate
            # into the single missing-store report above.
            labels_supported = False
        except Exception as e:
            errors.append(f"ListEnvironments failed: {e}")
    finally:
        await client.close()

    missing_flags: list[str] = []
    if labels_supported is False:
        missing_flags.append("--environment-metadata (--environment-store=configmaps)")
    if list_atespace_missing:
        missing_flags.append(f"--list-environments-atespaces={atespace}")
    ok = (labels_supported is True) and (list_allowed is True) and not errors
    return {
        "atespace": atespace,
        "ok": ok,
        "labels_supported": labels_supported,
        "list_allowed": list_allowed,
        "missing_flags": missing_flags,
        "errors": errors,
    }


async def _runs_async(
    endpoint: str, atespace: str, auth_token: str | None
) -> list[dict[str, Any]]:
    _validate_target_and_atespace(endpoint, atespace)
    client = Client(endpoint, auth_token=auth_token)
    try:
        await _require_labels_feature(client)
        envs = await _list_all_pages(
            client,
            atespace=atespace,
            page_size=1000,
            label_selector=None,
            deadline=None,
            clock=lambda: 0.0,
        )
    finally:
        await client.close()

    seen: set[str] = set()
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    for env in envs:
        if env.id in seen:
            continue
        seen.add(env.id)
        run_id = env.labels.get(FLEET_RUN_ID_LABEL, "")
        owner = env.labels.get(FLEET_OWNER_LABEL, "")
        if not run_id or not owner:
            continue
        key = (run_id, owner)
        entry = groups.get(key)
        if entry is None:
            entry = {"count": 0, "oldest": None}
            groups[key] = entry
        entry["count"] += 1
        if env.create_time is not None:
            ctime = (
                env.create_time
                if env.create_time.tzinfo is not None
                else env.create_time.replace(tzinfo=timezone.utc)
            )
            prev: datetime | None = entry["oldest"]
            if prev is None or ctime < prev:
                entry["oldest"] = ctime

    rows: list[dict[str, Any]] = []
    for (run_id, owner), entry in sorted(groups.items()):
        oldest: datetime | None = entry["oldest"]
        rows.append(
            {
                "run_id": run_id,
                "owner": owner,
                "count": entry["count"],
                "oldest_create_time": oldest.isoformat() if oldest is not None else None,
            }
        )
    return rows


def _build_parser() -> argparse.ArgumentParser:
    root_common = argparse.ArgumentParser(add_help=False)
    root_common.add_argument(
        "--endpoint",
        default=None,
        help="ate-env-api target (default: $ATE_ENV_API_TARGET or 127.0.0.1:7777)",
    )
    root_common.add_argument(
        "--atespace",
        default=None,
        help=f"target atespace (default: {DEFAULT_ATESPACE})",
    )
    root_common.add_argument(
        "--auth-token-file",
        default=None,
        help="file containing the bearer token (default: $SUBSTRATE_ENV_AUTH_TOKEN)",
    )

    sub_common = argparse.ArgumentParser(add_help=False)
    sub_common.add_argument(
        "--endpoint",
        default=argparse.SUPPRESS,
        help="ate-env-api target (default: $ATE_ENV_API_TARGET or 127.0.0.1:7777)",
    )
    sub_common.add_argument(
        "--atespace",
        default=argparse.SUPPRESS,
        help=f"target atespace (default: {DEFAULT_ATESPACE})",
    )
    sub_common.add_argument(
        "--auth-token-file",
        default=argparse.SUPPRESS,
        help="file containing the bearer token (default: $SUBSTRATE_ENV_AUTH_TOKEN)",
    )

    parser = argparse.ArgumentParser(
        prog="ate-env-fleet",
        parents=[root_common],
        description="Reap, sweep orphans, inspect, and verify labeled fleet environments.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    reap_p = subparsers.add_parser(
        "reap",
        parents=[sub_common],
        help="Reap environments for a run id (and optional owner).",
    )
    reap_p.add_argument("--run-id", required=True, help="fleet run id to reap")
    reap_p.add_argument("--owner", default=None, help="optional fleet owner id to scope reap")
    reap_p.add_argument("--dry-run", action="store_true", help="list matches without deleting")
    reap_p.add_argument("--json", action="store_true", dest="as_json", help="emit JSON output")

    orphans_p = subparsers.add_parser(
        "reap-orphans",
        parents=[sub_common],
        help="Reap orphaned fleet environments while sparing live runs or live owners.",
    )
    orphans_p.add_argument(
        "--alive-run",
        action="append",
        dest="alive_runs",
        default=None,
        help="live run id to spare (repeatable)",
    )
    orphans_p.add_argument("--run-id", default=None, help="run id for owner-mode orphan sweep")
    orphans_p.add_argument(
        "--alive-owner",
        action="append",
        dest="alive_owners",
        default=None,
        help="live owner id to spare within --run-id (repeatable)",
    )
    orphans_p.add_argument(
        "--min-age-s", type=float, default=60.0, help="minimum environment age in seconds (default: 60.0)"
    )
    orphans_p.add_argument("--dry-run", action="store_true", help="list matches without deleting")
    orphans_p.add_argument("--json", action="store_true", dest="as_json", help="emit JSON output")

    verify_p = subparsers.add_parser(
        "verify",
        parents=[sub_common],
        help="Verify no environments matching a run id (and optional owner) remain.",
    )
    verify_p.add_argument("--run-id", required=True, help="fleet run id to verify")
    verify_p.add_argument("--owner", default=None, help="optional fleet owner id")
    verify_p.add_argument(
        "--settle-s", type=float, default=0.0, help="settle window seconds (default: 0.0)"
    )
    verify_p.add_argument("--json", action="store_true", dest="as_json", help="emit JSON output")

    subparsers.add_parser(
        "check",
        parents=[sub_common],
        help="Check server label store support and ListEnvironments permission for an atespace.",
    )

    runs_p = subparsers.add_parser(
        "runs",
        parents=[sub_common],
        help="List fleet-labeled environments grouped by (run_id, owner).",
    )
    runs_p.add_argument("--json", action="store_true", dest="as_json", help="emit JSON output")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for ``ate-env-fleet`` and ``python -m ate_env_rl.cli``."""
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as e:
        return 0 if e.code in (None, 0) else 2

    endpoint = getattr(args, "endpoint", None)
    if endpoint is None:
        endpoint = os.environ.get("ATE_ENV_API_TARGET") or "127.0.0.1:7777"
    atespace = getattr(args, "atespace", None)
    if atespace is None:
        atespace = DEFAULT_ATESPACE
    auth_token_file = getattr(args, "auth_token_file", None)

    try:
        auth_token = _resolve_auth_token(auth_token_file)
        if args.command == "reap":
            report = reap_by_label(
                endpoint,
                args.run_id,
                atespace=atespace,
                owner=args.owner,
                auth_token=auth_token,
                dry_run=args.dry_run,
            )
            _print_reap_report(report, as_json=args.as_json)
            return 0 if report.ok else 1

        if args.command == "reap-orphans":
            report = reap_orphans(
                endpoint,
                atespace=atespace,
                alive_runs=args.alive_runs,
                run_id=args.run_id,
                alive_owners=args.alive_owners,
                min_age_s=args.min_age_s,
                auth_token=auth_token,
                dry_run=args.dry_run,
            )
            _print_reap_report(report, as_json=args.as_json)
            return 0 if report.ok else 1

        if args.command == "verify":
            vreport = verify_by_label(
                endpoint,
                args.run_id,
                atespace=atespace,
                owner=args.owner,
                auth_token=auth_token,
                settle_s=args.settle_s,
            )
            _print_verify_report(vreport, as_json=args.as_json)
            return 0 if vreport.clean else 1

        if args.command == "check":
            res = asyncio.run(_check_async(endpoint, atespace, auth_token))
            if res["ok"]:
                print(f"ok: labels and ListEnvironments are enabled for atespace {atespace}")
            else:
                for flag in res["missing_flags"]:
                    print(f"missing server configuration: {flag}", file=sys.stderr)
                for err in res["errors"]:
                    print(f"error: {err}", file=sys.stderr)
            return 0 if res["ok"] else 2

        if args.command == "runs":
            rows = asyncio.run(_runs_async(endpoint, atespace, auth_token))
            if args.as_json:
                print(json.dumps({"atespace": atespace, "runs": rows}))
            elif not rows:
                print(f"no fleet-labeled environments in atespace {atespace}")
            else:
                for row in rows:
                    oldest = row["oldest_create_time"] or "-"
                    run_id = _escape_tsv_field(row["run_id"])
                    owner = _escape_tsv_field(row["owner"])
                    print(f"{run_id}\t{owner}\t{row['count']}\t{oldest}")
            return 0
    except (ValidationError, PreflightError, EnvError, TimeoutError, ValueError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
