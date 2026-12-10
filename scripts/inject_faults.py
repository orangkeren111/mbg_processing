#!/usr/bin/env python3
"""Fault injection untuk membuktikan ketahanan pipeline (5 skenario di Bab 7).

Dataset Kaggle asli sudah bersih, jadi skrip ini membuat salinan yang sengaja dirusak:

  python3 scripts/inject_faults.py data     # -> data/raw/mbg_faulty.csv (batch/ETL)
  python3 scripts/inject_faults.py stream   # -> sisipkan berkas rusak/terlambat ke replay_staging/

Skenario `data` (dijalankan lewat ETL dengan RAW_DATA_PATH=file://.../mbg_faulty.csv):
  1. Null protein_type   -> 40 baris dikosongkan  (flag + imputasi "Unknown")
  2. Duplikat            -> 25 baris distribution_id digandakan  (dropDuplicates)
  3. Jarak di luar batas -> 15 baris jarak 250 km / -3 km  (karantina invalid_records)
Skenario `stream` (jalankan SETELAH split_batch_stream.py, SEBELUM streaming_job.py):
  4. Schema drift        -> part-00011.csv berisi 4 kolom  (dipindah ke bad_files/)
  5. Late arrival        -> part-00003-late.csv, salinan part-00003.csv  (upsert idempoten)
"""

import csv
import os
import random
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data/raw/mbg.csv"
REPLAY = Path(os.environ.get("REPLAY_STAGING_DIR", ROOT / "data/staging/replay_staging"))
FAULTY = Path(os.environ.get("FAULTY_CSV", ROOT / "data/raw/mbg_faulty.csv"))
SEED = 42


def inject_data():
    rnd = random.Random(SEED)
    with open(RAW, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        fields = reader.fieldnames
        rows = list(reader)

    idx = list(range(len(rows)))
    rnd.shuffle(idx)
    null_idx, dup_idx, far_idx = idx[:40], idx[40:65], idx[65:80]

    for i in null_idx:
        rows[i]["protein_type"] = ""
    for n, i in enumerate(far_idx):
        rows[i]["delivery_distance_km"] = "250.0" if n % 2 == 0 else "-3.0"
    duplicates = [dict(rows[i]) for i in dup_idx]
    rows.extend(duplicates)

    with open(FAULTY, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)
    print(f"Ditulis {FAULTY} ({len(rows)} baris): 40 null protein, 25 duplikat, 15 jarak tidak wajar")


def inject_stream():
    if not REPLAY.exists():
        sys.exit("replay_staging/ belum ada: jalankan split_batch_stream.py dulu")
    (REPLAY / "part-00011.csv").write_text("ID_BROKEN,Jawa Barat,short,abc\nrusak\n", encoding="utf-8")
    src = REPLAY / "part-00003.csv"
    if src.exists():
        shutil.copy(src, REPLAY / "part-00003-late.csv")
    print("Disisipkan: part-00011.csv (schema drift) dan part-00003-late.csv (late/duplicate arrival)")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    {"data": inject_data, "stream": inject_stream}.get(mode, lambda: sys.exit(__doc__))()
