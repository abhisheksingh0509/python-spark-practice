"""Day 23 — solutions."""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import exercises.day23_table_formats as ex  # noqa: E402


def _manifest_path(table_dir: Path) -> Path:
    return table_dir / "_manifest.json"


def _read_manifest(table_dir: Path) -> dict:
    p = _manifest_path(table_dir)
    return json.loads(p.read_text()) if p.exists() else {"current": 0, "versions": {}}


def _write_manifest(table_dir: Path, manifest: dict) -> None:
    # Write to a temp file then rename: os.replace is atomic on POSIX, so a reader either sees
    # the old manifest or the new one, never a truncated one. Same idea as a commit.
    p = _manifest_path(table_dir)
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(manifest, indent=2))
    tmp.replace(p)


def commit(spark, df, table_dir):
    table_dir.mkdir(parents=True, exist_ok=True)
    manifest = _read_manifest(table_dir)
    version = manifest["current"] + 1

    # 1. DATA FIRST, into a brand-new directory. Older versions are never touched, so readers
    #    on an old snapshot keep working -- that is snapshot isolation.
    df.write.mode("overwrite").parquet(str(table_dir / f"v{version}"))

    # 2. POINTER LAST. A crash between the two leaves orphan files nobody can see, which is the
    #    safe failure. The reverse order would expose a version whose data does not exist yet.
    manifest["versions"][str(version)] = {"row_count": df.count()}
    manifest["current"] = version
    _write_manifest(table_dir, manifest)
    return version


def read_table(spark, table_dir, version=None):
    manifest = _read_manifest(table_dir)
    v = version if version is not None else manifest["current"]
    if str(v) not in manifest["versions"]:
        # Fail loudly. Silently falling back to another version is how you serve stale data
        # under the name of a version that no longer exists.
        raise FileNotFoundError(f"version {v} is not in the manifest (vacuumed?)")
    return spark.read.parquet(str(table_dir / f"v{v}"))


def history(table_dir):
    manifest = _read_manifest(table_dir)
    return [{"version": int(v), "row_count": meta["row_count"]}
            for v, meta in sorted(manifest["versions"].items(), key=lambda kv: int(kv[0]))]


def vacuum(table_dir, keep_last):
    manifest = _read_manifest(table_dir)
    versions = sorted(int(v) for v in manifest["versions"])
    doomed = versions[:-keep_last] if keep_last < len(versions) else []
    for v in doomed:
        shutil.rmtree(table_dir / f"v{v}", ignore_errors=True)
        manifest["versions"].pop(str(v), None)
    _write_manifest(table_dir, manifest)
    return sorted(doomed)


def restore(spark, table_dir, version):
    # Roll FORWARD: re-commit old data as a new version. History stays append-only and auditable,
    # and anyone reading v3 while you restore keeps reading v3.
    return commit(spark, read_table(spark, table_dir, version), table_dir)


ex.commit = commit
ex.read_table = read_table
ex.history = history
ex.vacuum = vacuum
ex.restore = restore

if __name__ == "__main__":
    ex.main()
    print("""
Notes worth internalising
  * The commit protocol is "data first, pointer last, pointer swap atomic". Every table format
    is a more sophisticated version of those nine words.
  * Snapshot isolation falls out for free from never mutating an existing version.
  * VACUUM is the one irreversible operation here. Retention must exceed your longest-running
    reader and any streaming checkpoint -- that is why Delta guards it with a 7-day default and
    makes you override a safety flag to go lower.
  * RESTORE as a roll-forward keeps the audit trail. Deleting versions to "undo" destroys the
    evidence of what happened, which is exactly what an auditor will ask for.
  * Delta vs Iceberg in one line each: Delta = deepest Spark/Databricks integration, excellent
    MERGE, liquid clustering. Iceberg = engine-neutral by design, hidden partitioning and
    partition evolution, manifest metadata that scales to very large tables. Hudi = strongest
    at high-frequency streaming upserts (record-level index, MOR).
""")
