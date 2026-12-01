"""Deterministic split of HDFS /clean/cleaned.csv into batch (10k) and streaming (3k)."""

import hashlib
import os
import subprocess
from pathlib import Path

HDFS_INPUT_DIR = "/clean/cleaned.csv"
HDFS_BATCH_DIR = "/batch"
STAGING_DIR = Path("data/staging/replay_staging")
BATCH_LIMIT = 10000
BATCH_PARTS = 4
STREAM_PARTS = 10
SEED = "mbg_seed_42"


def read_hdfs_csv_lines(hdfs_dir: str) -> list[str]:
    """Read all non-empty lines from HDFS CSV part files."""
    proc = subprocess.run(
        ["hdfs", "dfs", "-cat", f"{hdfs_dir}/part-*.csv"],
        capture_output=True,
        text=True,
        check=True,
    )
    return [line for line in proc.stdout.splitlines() if line.strip()]


def deterministic_key(line: str) -> str:
    """Hash distribution_id (first column) with fixed seed for deterministic ordering."""
    dist_id = line.split(",", 1)[0]
    return hashlib.sha256(f"{SEED}:{dist_id}".encode("utf-8")).hexdigest()


def write_chunks(lines: list[str], num_parts: int, out_dir: Path, start_idx: int) -> list[Path]:
    """Split lines evenly into num_parts files and return written paths."""
    out_dir.mkdir(parents=True, exist_ok=True)
    chunk_size = (len(lines) + num_parts - 1) // num_parts
    paths = []
    for i in range(num_parts):
        chunk = lines[i * chunk_size : (i + 1) * chunk_size]
        file_path = out_dir / f"part-{start_idx + i:05d}.csv"
        file_path.write_text("\n".join(chunk) + ("\n" if chunk else ""), encoding="utf-8")
        paths.append(file_path)
    return paths


def main():
    lines = read_hdfs_csv_lines(HDFS_INPUT_DIR)
    lines.sort(key=deterministic_key)

    batch_lines = lines[:BATCH_LIMIT]
    stream_lines = lines[BATCH_LIMIT : BATCH_LIMIT + 3000]

    # Write batch parts locally then upload to HDFS /batch/part-0000{0..3}.csv
    tmp_batch_dir = Path("data/staging/batch_tmp")
    batch_files = write_chunks(batch_lines, BATCH_PARTS, tmp_batch_dir, start_idx=0)
    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", HDFS_BATCH_DIR], check=True)
    for fpath in batch_files:
        subprocess.run(["hdfs", "dfs", "-put", "-f", str(fpath), f"{HDFS_BATCH_DIR}/{fpath.name}"], check=True)

    # Write streaming parts to data/staging/replay_staging/part-0000{1..10}.csv
    write_chunks(stream_lines, STREAM_PARTS, STAGING_DIR, start_idx=1)


if __name__ == "__main__":
    main()
