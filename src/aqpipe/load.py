"""Load: move validated raw files into DuckDB.

Insert-only and idempotent. A file already registered in raw.ingestions is
skipped, so running the loader twice (a replay, or a retried flow) adds nothing.
Each file is hashed again before insert: if the bytes on disk no longer match
the manifest, the load stops instead of quietly loading different data.

    python -m aqpipe.load            # replay the whole manifest, safely
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime

from . import config, db


class LoadError(RuntimeError):
    """Raised when a landed file cannot be loaded as registered."""


def read_manifest() -> list[dict]:
    if not config.MANIFEST_PATH.exists():
        return []
    lines = config.MANIFEST_PATH.read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines if line.strip()]


def load_records(records: list[dict], con=None) -> dict:
    own_connection = con is None
    con = con or db.connect()
    try:
        db.ensure_raw_schema(con)
        already = {row[0] for row in con.execute("select file_path from raw.ingestions").fetchall()}
        loaded = skipped = 0
        for record in records:
            if record["file_path"] in already:
                skipped += 1
                continue
            path = config.REPO_ROOT / record["file_path"]
            if not path.exists():
                raise LoadError(f"{record['ingestion_id']}: manifest points at a missing file {path}")
            body = path.read_bytes()
            digest = hashlib.sha256(body).hexdigest()
            if digest != record["sha256"]:
                raise LoadError(
                    f"{record['ingestion_id']}: file no longer matches the manifest "
                    f"(sha256 {digest[:12]} != {record['sha256'][:12]})"
                )
            payload = json.loads(body)
            fetched_at = datetime.fromisoformat(record["fetched_at"]).replace(tzinfo=None)
            con.execute("begin transaction")
            try:
                con.execute(
                    """insert into raw.ingestions
                       (ingestion_id, source, city_slug, endpoint, request_url, fetched_at,
                        file_path, sha256, byte_size, row_count)
                       values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    [
                        record["ingestion_id"], record["source"], record["city_slug"],
                        record["endpoint"], record["request_url"], fetched_at,
                        record["file_path"], record["sha256"], record["byte_size"],
                        record["row_count"],
                    ],
                )
                con.execute(
                    f"""insert into {db.PAYLOAD_TABLE[record['source']]}
                        (ingestion_id, city_slug, fetched_at, file_path, payload)
                        values (?, ?, ?, ?, ?::json)""",
                    [record["ingestion_id"], record["city_slug"], fetched_at,
                     record["file_path"], json.dumps(payload)],
                )
                con.execute("commit")
            except Exception:
                con.execute("rollback")
                raise
            loaded += 1
        return {"loaded": loaded, "skipped": skipped, "in_manifest": len(records)}
    finally:
        if own_connection:
            con.close()


def main() -> None:
    records = read_manifest()
    if not records:
        print("manifest is empty: run `python -m aqpipe.ingest` first")
        return
    result = load_records(records)
    print(f"loaded {result['loaded']}, skipped {result['skipped']} already loaded, "
          f"{result['in_manifest']} in manifest")


if __name__ == "__main__":
    main()
