"""Deterministic split of HDFS /clean/cleaned.csv into batch (10k) and streaming (3k)."""

import hashlib
import os
import shutil
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
HDFS_BASE = os.environ.get("HDFS_BASE", "").rstrip("/")  # mis. /fault untuk uji fault injection
HDFS_INPUT_DIR = f"{HDFS_BASE}/clean/cleaned.csv"
HDFS_BATCH_DIR = f"{HDFS_BASE}/batch"
STAGING_DIR = Path(os.environ.get("REPLAY_STAGING_DIR", REPO_ROOT / "data/staging/replay_staging"))
STREAM_INPUT_DIR = Path(os.environ.get("STREAM_INPUT_DIR", REPO_ROOT / "stream_input"))
BAD_FILES_DIR = Path(os.environ.get("BAD_FILES_DIR", REPO_ROOT / "bad_files"))
TMP_BATCH_DIR = Path(os.environ.get("TMP_BATCH_DIR", REPO_ROOT / "data/staging/batch_tmp"))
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


def reset_dir(path: Path):
    """Kosongkan direktori supaya sisa run sebelumnya tidak ikut terbaca."""
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)


def main():
    lines = read_hdfs_csv_lines(HDFS_INPUT_DIR)
    lines.sort(key=deterministic_key)

    batch_lines = lines[:BATCH_LIMIT]
    stream_lines = lines[BATCH_LIMIT : BATCH_LIMIT + 3000]
    print(f"Total baris bersih: {len(lines)} -> batch: {len(batch_lines)}, stream: {len(stream_lines)}")
    if len(lines) < BATCH_LIMIT + 3000:
        print("[WARN] Baris bersih kurang dari 13.000; jalur stream lebih kecil dari 3.000.")

    # Bersihkan sisa run sebelumnya (replay, stream_input, bad_files, output batch lama).
    for d in (STAGING_DIR, STREAM_INPUT_DIR, BAD_FILES_DIR, TMP_BATCH_DIR):
        reset_dir(d)
    subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", f"{HDFS_BATCH_DIR}/output"], check=True)
    subprocess.run(["hdfs", "dfs", "-rm", "-f", "-skipTrash", f"{HDFS_BATCH_DIR}/part-*.csv"], check=True)

    # Tulis batch ke lokal lalu unggah ke HDFS /batch/part-0000{0..3}.csv
    batch_files = write_chunks(batch_lines, BATCH_PARTS, TMP_BATCH_DIR, start_idx=0)
    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", HDFS_BATCH_DIR], check=True)
    for fpath in batch_files:
        subprocess.run(["hdfs", "dfs", "-put", "-f", str(fpath), f"{HDFS_BATCH_DIR}/{fpath.name}"], check=True)

    # Write streaming parts to data/staging/replay_staging/part-0000{1..10}.csv
    write_chunks(stream_lines, STREAM_PARTS, STAGING_DIR, start_idx=1)


if __name__ == "__main__":
    main()
