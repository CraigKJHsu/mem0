#!/usr/bin/env python3
"""Losslessly copy Mem0 REST records into a newly configured collection.

The script is intentionally append-only: it never deletes or updates source or
target memories.  Each copied row carries the original memory id in metadata so
reruns can skip records that have already been imported.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from dotenv import dotenv_values


MIGRATION_ID_KEY = "_migration_source_id"
MIGRATION_COLLECTION_KEY = "_migration_source_collection"
MIGRATION_METADATA_KEY = "_migration_source_metadata"


def _request(
    base_url: str,
    api_key: str,
    method: str,
    path: str,
    *,
    body: dict[str, Any] | None = None,
    timeout: float = 60.0,
) -> Any:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    request = urllib.request.Request(
        f"{base_url.rstrip('/')}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "X-API-Key": api_key},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        payload = response.read()
    return json.loads(payload.decode("utf-8")) if payload else {}


def _load_source(path: Path) -> list[dict[str, Any]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    rows = payload.get("results") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ValueError("source export must contain a results list")
    source_ids = [str(row.get("id") or "") for row in rows]
    if not rows or any(not source_id for source_id in source_ids):
        raise ValueError("source export contains no rows or a row without an id")
    if len(source_ids) != len(set(source_ids)):
        raise ValueError("source export contains duplicate ids")
    if any(not str(row.get("memory") or "").strip() for row in rows):
        raise ValueError("source export contains an empty memory")
    return rows


def _target_migration_ids(base_url: str, api_key: str, limit: int) -> tuple[set[str], int]:
    payload = _request(base_url, api_key, "GET", f"/memories?top_k={limit}")
    rows = payload.get("results", []) if isinstance(payload, dict) else []
    migration_ids: set[str] = set()
    for row in rows:
        metadata = row.get("metadata") if isinstance(row, dict) else None
        source_id = metadata.get(MIGRATION_ID_KEY) if isinstance(metadata, dict) else None
        if source_id:
            migration_ids.add(str(source_id))
    return migration_ids, len(rows)


def _copy_payload(row: dict[str, Any], source_collection: str) -> dict[str, Any]:
    source_metadata = dict(row.get("metadata") or {})
    metadata = dict(source_metadata)
    metadata[MIGRATION_ID_KEY] = str(row["id"])
    metadata[MIGRATION_COLLECTION_KEY] = source_collection
    # Mem0 reserves fields such as ``role`` and may normalize them while it
    # builds the vector payload. Keep an exact nested copy for audit/readback.
    metadata[MIGRATION_METADATA_KEY] = source_metadata
    if row.get("created_at") is not None:
        metadata.setdefault("_migration_source_created_at", row["created_at"])
    if row.get("updated_at") is not None:
        metadata.setdefault("_migration_source_updated_at", row["updated_at"])

    body: dict[str, Any] = {
        "messages": [{"role": "assistant", "content": str(row["memory"])}],
        "infer": False,
        "metadata": metadata,
    }
    for key in ("user_id", "agent_id", "run_id", "expiration_date"):
        if row.get(key) is not None:
            body[key] = row[key]
    if not any(body.get(key) for key in ("user_id", "agent_id", "run_id")):
        raise ValueError(f"source row {row['id']} has no identity")
    return body


def _copy_one(
    base_url: str,
    api_key: str,
    row: dict[str, Any],
    source_collection: str,
    timeout: float,
) -> tuple[str, str]:
    source_id = str(row["id"])
    try:
        _request(
            base_url,
            api_key,
            "POST",
            "/memories",
            body=_copy_payload(row, source_collection),
            timeout=timeout,
        )
        return source_id, "copied"
    except urllib.error.HTTPError as exc:
        return source_id, f"http_{exc.code}"
    except (OSError, TimeoutError, ValueError) as exc:
        return source_id, type(exc).__name__


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--base-url", default="http://127.0.0.1:8888")
    parser.add_argument("--source-collection", required=True)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--timeout", type=float, default=60.0)
    parser.add_argument("--target-limit", type=int, default=10_000)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    if not 1 <= args.workers <= 32:
        raise ValueError("workers must be between 1 and 32")
    source_rows = _load_source(args.source)
    env = dotenv_values(args.env_file)
    api_key = str(env.get("ADMIN_API_KEY") or os.environ.get("ADMIN_API_KEY") or "")
    if not api_key:
        raise ValueError("ADMIN_API_KEY is not configured")

    existing_ids, target_count_before = _target_migration_ids(
        args.base_url, api_key, args.target_limit
    )
    pending = [row for row in source_rows if str(row["id"]) not in existing_ids]
    print(
        json.dumps(
            {
                "source_count": len(source_rows),
                "target_count_before": target_count_before,
                "already_copied": len(source_rows) - len(pending),
                "pending": len(pending),
                "dry_run": args.dry_run,
            },
            sort_keys=True,
        ),
        flush=True,
    )
    if args.dry_run or not pending:
        return 0

    counts: dict[str, int] = {}
    completed = 0
    started = time.monotonic()
    lock = threading.Lock()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as executor:
        futures = [
            executor.submit(
                _copy_one,
                args.base_url,
                api_key,
                row,
                args.source_collection,
                args.timeout,
            )
            for row in pending
        ]
        for future in concurrent.futures.as_completed(futures):
            _, status = future.result()
            with lock:
                counts[status] = counts.get(status, 0) + 1
                completed += 1
                if completed % 100 == 0 or completed == len(pending):
                    print(
                        json.dumps(
                            {
                                "completed": completed,
                                "pending_total": len(pending),
                                "elapsed_seconds": round(time.monotonic() - started, 1),
                                "statuses": counts,
                            },
                            sort_keys=True,
                        ),
                        flush=True,
                    )

    copied_ids, target_count_after = _target_migration_ids(
        args.base_url, api_key, args.target_limit
    )
    source_ids = {str(row["id"]) for row in source_rows}
    missing = sorted(source_ids - copied_ids)
    summary = {
        "source_count": len(source_rows),
        "target_count_after": target_count_after,
        "verified_copied": len(source_ids & copied_ids),
        "missing": len(missing),
        "statuses": counts,
    }
    print(json.dumps(summary, sort_keys=True), flush=True)
    return 0 if not missing else 2


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"migration_error={type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(1)
