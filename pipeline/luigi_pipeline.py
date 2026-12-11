r"""Orkestrasi pipeline MBG dengan Luigi (pengganti Oozie).

Lima task berurutan, sama dengan langkah manual di README:

    EtlTask -> SplitTask -> BatchMapReduceTask -> LoadBatchTask -> StreamingTask
                                                                   \-> MbgPipeline (wrapper)

Setiap task menulis berkas penanda (marker) di ``luigi_markers/<run_id>/``.
Task yang penandanya sudah ada dianggap selesai dan dilewati, jadi bila satu
tahap gagal cukup jalankan ulang perintah yang sama: Luigi melanjutkan dari
tahap yang gagal. Untuk menjalankan semuanya dari awal pakai ``--run-id`` baru
atau hapus folder penandanya.

Contoh (di WSL, dari folder repo, venv aktif):

    python pipeline/luigi_pipeline.py                      # local scheduler
    python pipeline/luigi_pipeline.py --run-id ulang-1     # paksa jalan dari awal
    python pipeline/luigi_pipeline.py --scheduler          # pakai luigid (UI :8082)
"""
from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import luigi

REPO_ROOT = Path(__file__).resolve().parent.parent
MARKER_ROOT = Path(os.environ.get("LUIGI_MARKER_DIR", REPO_ROOT / "luigi_markers"))
LOG_ROOT = Path(os.environ.get("LUIGI_LOG_DIR", REPO_ROOT / "logs" / "luigi"))
# Awalan path HDFS (kosong = default /batch, /clean). Dipakai juga oleh skrip pipeline, mis. HDFS_BASE=/fault
# untuk run terisolasi bersama MONGO_DB=<nama db uji>. Default tidak berubah.
HDFS_BASE = os.environ.get("HDFS_BASE", "").rstrip("/")


def _env() -> dict:
    """Lingkungan proses anak: pastikan JAVA/HADOOP/SPARK ada di PATH."""
    env = os.environ.copy()
    env.setdefault("JAVA_HOME", "/usr/lib/jvm/java-11-openjdk-amd64")
    env.setdefault("HADOOP_HOME", "/usr/local/hadoop")
    env.setdefault("HADOOP_CONF_DIR", os.path.join(env["HADOOP_HOME"], "etc/hadoop"))
    if "SPARK_HOME" not in env:
        try:  # pip pyspark membawa spark-submit sendiri
            import pyspark

            env["SPARK_HOME"] = os.path.dirname(pyspark.__file__)
        except ImportError:
            env["SPARK_HOME"] = os.path.expanduser("~/spark")
    env.setdefault("PYSPARK_PYTHON", sys.executable)
    paths = [
        os.path.join(env["JAVA_HOME"], "bin"),
        os.path.join(env["HADOOP_HOME"], "bin"),
        os.path.join(env["SPARK_HOME"], "bin"),
        os.path.dirname(sys.executable),
    ]
    env["PATH"] = os.pathsep.join(paths + [env.get("PATH", "")])
    return env


class MbgStep(luigi.Task):
    """Basis: jalankan satu perintah shell, tulis marker bila exit code 0."""

    run_id = luigi.Parameter(default=dt.date.today().isoformat())
    step_name = ""  # diisi subclass

    def command(self, env: dict) -> list[list[str]]:
        raise NotImplementedError

    def output(self):
        return luigi.LocalTarget(str(MARKER_ROOT / self.run_id / f"{self.step_name}.done"))

    def run(self):
        env = _env()
        LOG_ROOT.mkdir(parents=True, exist_ok=True)
        log_path = LOG_ROOT / f"{self.run_id}_{self.step_name}.log"
        started = time.time()
        with open(log_path, "w", encoding="utf-8") as log:
            for cmd in self.command(env):
                log.write(f"$ {' '.join(cmd)}\n")
                log.flush()
                proc = subprocess.run(cmd, cwd=REPO_ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
                if proc.returncode != 0:
                    raise RuntimeError(
                        f"[{self.step_name}] gagal (exit {proc.returncode}): {' '.join(cmd)}. Lihat {log_path}"
                    )
        info = {
            "step": self.step_name,
            "run_id": self.run_id,
            "finished_at": dt.datetime.now().isoformat(timespec="seconds"),
            "duration_sec": round(time.time() - started, 1),
            "log": str(log_path),
        }
        with self.output().open("w") as f:
            json.dump(info, f, indent=2)


class EtlTask(MbgStep):
    """1. ETL + PCA (Spark) -> HDFS /clean + Mongo pca_kitchens."""

    step_name = "1_etl"

    def command(self, env):
        return [["spark-submit", "pipeline/etl_job.py"]]


class SplitTask(MbgStep):
    """2. Split 10k batch (HDFS /batch) / 3k stream (replay_staging)."""

    step_name = "2_split"

    def requires(self):
        return EtlTask(run_id=self.run_id)

    def command(self, env):
        return [[sys.executable, "pipeline/split_batch_stream.py"]]


class BatchMapReduceTask(MbgStep):
    """3. Batch layer: Hadoop Streaming (4 map, 2 reduce) -> HDFS /batch/output."""

    step_name = "3_batch_mapreduce"
    reduces = luigi.IntParameter(default=2)

    def requires(self):
        return SplitTask(run_id=self.run_id)

    def command(self, env):
        jars = sorted(glob.glob(os.path.join(env["HADOOP_HOME"], "share/hadoop/tools/lib/hadoop-streaming-*.jar")))
        if not jars:
            raise RuntimeError("hadoop-streaming jar tidak ditemukan di $HADOOP_HOME/share/hadoop/tools/lib")
        py = "python3"
        return [
            ["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", f"{HDFS_BASE}/batch/output"],
            [
                "hadoop", "jar", jars[0],
                "-D", f"mapreduce.job.reduces={self.reduces}",
                "-files", "pipeline/mapper.py,pipeline/reducer.py",
                "-mapper", f"{py} mapper.py",
                "-reducer", f"{py} reducer.py",
                "-input", f"{HDFS_BASE}/batch/part-*.csv",
                "-output", f"{HDFS_BASE}/batch/output",
            ],
        ]


class LoadBatchTask(MbgStep):
    """4. Muat /batch/output ke MongoDB (batch_province_summary)."""

    step_name = "4_load_batch"

    def requires(self):
        return BatchMapReduceTask(run_id=self.run_id)

    def command(self, env):
        return [["spark-submit", "pipeline/load_batch_to_atlas.py"]]


class StreamingTask(MbgStep):
    """5. Speed layer: Spark Structured Streaming atas 10 berkas replay."""

    step_name = "5_streaming"
    demo_mode = luigi.BoolParameter(default=True)

    def requires(self):
        return LoadBatchTask(run_id=self.run_id)

    def command(self, env):
        env["STREAM_EXIT_WHEN_DONE"] = "1"
        env["DEMO_MODE"] = "1" if self.demo_mode else "0"
        cmds = []
        # streaming_job.py memindahkan (mengonsumsi) berkas replay dan menghapus
        # stream_input/ di awal. Bila task ini diulang tanpa SplitTask, replay_staging
        # sudah kosong dan stream_province_summary akan kosong. Split bersifat
        # deterministik, jadi aman dibuat ulang di sini.
        staging = Path(env.get("REPLAY_STAGING_DIR", REPO_ROOT / "data/staging/replay_staging"))
        if not list(staging.glob("part-*.csv")):
            cmds.append([sys.executable, "pipeline/split_batch_stream.py"])
        cmds.append(["spark-submit", "pipeline/streaming_job.py"])
        return cmds


class MbgPipeline(luigi.WrapperTask):
    """Seluruh pipeline Lambda MBG."""

    run_id = luigi.Parameter(default=dt.date.today().isoformat())

    def requires(self):
        return StreamingTask(run_id=self.run_id)


def main() -> int:
    parser = argparse.ArgumentParser(description="Jalankan pipeline MBG dengan Luigi")
    parser.add_argument("--run-id", default=dt.date.today().isoformat(),
                        help="ID run; marker disimpan di luigi_markers/<run-id>/ (default: tanggal hari ini)")
    parser.add_argument("--scheduler", action="store_true",
                        help="pakai luigid (central scheduler, UI http://localhost:8082) bukan local scheduler")
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--fresh", action="store_true",
                        help="hapus penanda run-id ini dulu supaya semua tahap jalan ulang (default: lanjut dari yang gagal)")
    args = parser.parse_args()

    run_markers = MARKER_ROOT / args.run_id
    if args.fresh and run_markers.exists():
        shutil.rmtree(run_markers)
        print(f"[luigi] --fresh: penanda {run_markers} dihapus")
    elif run_markers.exists():
        # Penanda bisa basi bila HDFS/database dibersihkan sesudah run sebelumnya.
        clean_dir = f"{HDFS_BASE}/clean/cleaned.csv"
        probe = subprocess.run(["hdfs", "dfs", "-test", "-d", clean_dir], env=_env(),
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if (run_markers / "1_etl.done").exists() and probe.returncode != 0:
            print(f"[luigi] PERINGATAN: penanda {run_markers} ada tetapi {clean_dir} tidak ada di HDFS "
                  f"(data dihapus?). Tahap yang bertanda selesai akan dilewati; jalankan ulang dengan --fresh "
                  f"atau --run-id baru.", file=sys.stderr)

    ok = luigi.build(
        [MbgPipeline(run_id=args.run_id)],
        local_scheduler=not args.scheduler,
        workers=args.workers,
        detailed_summary=True,
    )
    return 0 if ok.scheduling_succeeded and ok.status.name in ("SUCCESS", "SUCCESS_WITH_RETRY") else 1


if __name__ == "__main__":
    sys.exit(main())
