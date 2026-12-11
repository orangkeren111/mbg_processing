# Laporan Run End-to-End — 11 Desember 2026

Pipeline dijalankan penuh di laptop Windows + WSL, dari data mentah sampai dashboard.
Orkestrasi memakai **Luigi** (Oozie ditinggalkan, lihat bagian "Keputusan" di bawah).

## Lingkungan yang dipakai

| Komponen | Nilai |
|---|---|
| WSL distro | Ubuntu-24.04 (bukan distro "Ubuntu") |
| Folder repo | `/mnt/c/Kuliah/BigData/Project/mbg_processing` (diakses langsung dari Windows, tanpa salinan di `~`) |
| Java | OpenJDK 11 (`/usr/lib/jvm/java-11-openjdk-amd64`) |
| Hadoop | 3.4.3 (`/usr/local/hadoop`) |
| Spark | PySpark 3.5.10 dari pip (tidak ada Spark standalone) |
| Python | 3.12, venv `~/.venvs/mbg` |
| Luigi | 3.8.1 |
| MongoDB | mongod lokal di WSL, `mongodb://127.0.0.1:27018`, DB `mbg` |
| Dataset | Kaggle `luthfimuthathohirin/indonesia-makan-bergizi-gratis-mbg-telemetry` → `data/raw/mbg.csv` (13.000 baris, 26 kolom) |

Skrip bantu `~/mbg_env.sh` (di luar repo, per-laptop) mengaktifkan venv dan menyetel
`JAVA_HOME`, `HADOOP_HOME`, `HADOOP_CONF_DIR`, `SPARK_HOME`, `PYSPARK_PYTHON`, `PATH`,
lalu pindah ke folder repo.

## Cara menjalankan

```bash
# Terminal 1 (WSL) — layanan, biarkan terbuka
cd /mnt/c/Kuliah/BigData/Project/mbg_processing
scripts/start_all.sh start      # mongod :27018, NameNode, DataNode, ResourceManager, NodeManager

# Terminal 2 (WSL) — pipeline
source ~/mbg_env.sh
python pipeline/luigi_pipeline.py --run-id <nama-run>

# Terminal 3 & 4 (PowerShell Windows) — dashboard
cd presentation\server ; npm start      # API http://localhost:3000
cd presentation\client ; npm run dev    # UI  http://localhost:5173
```

## Hasil run `run-2026-12-11b`

Luigi: 6 task dijadwalkan, 6 sukses, tanpa task gagal. Total ± 4,8 menit.

| Tahap | Task Luigi | Durasi |
|---|---|---|
| 1. ETL + PCA (Spark) | `EtlTask` | 62,6 dtk |
| 2. Split batch/stream | `SplitTask` | 16,4 dtk |
| 3. Batch layer (Hadoop Streaming) | `BatchMapReduceTask` | 7,0 dtk |
| 4. Muat batch ke MongoDB | `LoadBatchTask` | 10,4 dtk |
| 5. Speed layer (Spark Streaming) | `StreamingTask` | 187,8 dtk |

### Angka hasil

| Koleksi MongoDB | Jumlah dokumen |
|---|---|
| `pca_kitchens` | 13.000 |
| `batch_province_summary` | 114 |
| `stream_province_summary` | 114 |

- ETL: 13.000 baris mentah → 13.000 baris bersih. Duplikat 0, null 0, provinsi tak terpetakan 0,
  `protein_type` yang diimputasi 0.
- PCA (k=3): varians dijelaskan 87,8% (PC1 56,4%, PC2 18,4%, PC3 13,0%).
- Split: 10.000 baris batch (4 berkas di HDFS `/batch/part-0000{0..3}.csv`) +
  3.000 baris stream (10 berkas `data/staging/replay_staging/part-000{01..10}.csv`).
- MapReduce: 4 map task (1 per berkas input) + 2 reduce task; map input 10.000 baris,
  reduce output 114 baris (58 + 56).
- Streaming: 10 berkas replay diproses, interval 15 detik per berkas, berhenti otomatis
  (`DEMO_MODE=1`, `STREAM_EXIT_WHEN_DONE=1`).
- Dashboard: tampilan Combined menunjukkan batch 10.000 + stream 3.000 = 13.000 dapur,
  provinsi terbanyak Jawa Barat (1.192 batch + 341 stream = 1.533).

## Keputusan dan catatan untuk tim

1. **Orkestrasi: Luigi, bukan Oozie.** Oozie 5.2.1 tidak bisa dibangun untuk Hadoop 3
   (lihat `docs/changelog.md` 2026-12-09). Luigi dipilih karena ringan (`pip install luigi`),
   pipeline ditulis dengan Python biasa, dan task yang output-nya sudah ada otomatis dilewati.
   Folder `pipeline/oozie/` **disimpan sebagai arsip** untuk dokumentasi desain awal, tidak dipakai lagi.
2. **MongoDB lokal, bukan Atlas.** Run ini memakai mongod di WSL karena kredensial Atlas tidak
   tersedia di laptop ini. Untuk memakai Atlas, ganti `MONGO_URI` di `pipeline/.env` dan
   `presentation/server/.env`, lalu jalankan ulang tahap `load` dan `stream`. Angka hasilnya sama.
3. **MapReduce jalan di LocalJobRunner, bukan YARN.** Job tercatat sebagai `job_local...`, jadi run ini
   **belum menghasilkan bukti paralelisme di YARN UI**. Paralelisme tetap terlihat dari counter
   (4 map + 2 reduce). Untuk screenshot YARN UI, `mapreduce.framework.name=yarn` di
   `mapred-site.xml` perlu dipastikan terbaca oleh job.
4. **Spark standalone tidak dipasang.** `spark-submit` berasal dari paket pip `pyspark`;
   `SPARK_HOME` harus menunjuk ke folder paket itu, bukan `~/spark` seperti di README lama.
5. **`data/raw/mbg.csv` tidak ada di repo** (sengaja, lihat `.gitignore`). Anggota tim yang baru
   perlu mengunduhnya sendiri dari Kaggle dengan slug di tabel lingkungan di atas.

## Bukti yang masih perlu diambil

- `evidence/yarn_parallelism.png` — butuh job berjalan di YARN (lihat catatan 3).
- Screenshot UI Luigi (`luigid --port 8082` + `--scheduler`) sebagai pengganti
  `evidence/oozie_success.png`.
- Screenshot jumlah koleksi di Atlas, bila jadi memakai Atlas.
