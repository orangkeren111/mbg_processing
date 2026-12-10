# Hasil fault injection (angka nyata)

Dijalankan 10 Des 2026 di WSL lewat `scripts/run_fault_demo.sh`. Seluruh run **terisolasi** dari data utama: HDFS di `/fault`,
database MongoDB `mbg_fault`, folder lokal `/tmp/mbg_fault`. Database `mbg` (bersih: pca_kitchens 13000, batch 114, stream 114)
tidak tersentuh, jadi tidak perlu pemulihan. Bukti ada di `evidence/`.

Perintah (setara dengan README, dengan override path):
```bash
python3 scripts/inject_faults.py data
RAW_DATA_PATH=file://.../mbg_faulty.csv spark-submit pipeline/etl_job.py
python3 pipeline/split_batch_stream.py
python3 scripts/inject_faults.py stream
hadoop jar hadoop-streaming-*.jar ... -input '/fault/batch/part-*.csv' -output /fault/batch/output   # YARN
spark-submit pipeline/load_batch_to_atlas.py
DEMO_MODE=1 spark-submit pipeline/streaming_job.py
```
Variabel isolasi: `HDFS_BASE=/fault MONGO_DB=mbg_fault REPLAY_STAGING_DIR STREAM_INPUT_DIR BAD_FILES_DIR TMP_BATCH_DIR CHECKPOINT_PATH FAULTY_CSV`.

## Lima skenario

| # | Skenario | Deteksi | Penanganan | Lokasi output | Angka nyata |
|---|----------|---------|------------|---------------|-------------|
| 1 | Null `protein_type` | hitung null per kolom di ETL | diisi "Unknown", dicatat | `data_quality_log` (layer etl) | null protein 40, `protein_type_imputed` 40 |
| 2 | Duplikat `distribution_id` | `dropDuplicates` | baris ganda dibuang | `data_quality_log` | total_raw 13025, after_dedup 13000, `duplicates_removed` 25 |
| 3 | Jarak di luar 0-100 km | aturan validasi ETL | dikarantina, tidak masuk PCA/batch/stream | koleksi `invalid_records` | `invalid_count` 15, semua `distance_out_of_range`; valid 12985 |
| 4 | Schema drift (part-00011.csv, 4 kolom) | `validate_file` di feeder | dipindah ke `bad_files/`, tidak diproses Spark | `bad_files/part-00011.csv`, event `bad_file` di log | alasan "line 1: expected 8 columns, got 4" |
| 5 | Late/duplicate arrival (part-00003-late.csv) | `batch_id` sama (3) | upsert idempoten, tidak dihitung ganda | `stream_province_summary`, log stream | `duplicate_groups_skipped` 86; total stream 2985 (tidak ganda) |

Total akhir: batch 10.000 + stream 2.985 = 12.985 dapur valid (13.025 - 25 duplikat - 15 karantina). Cocok dengan ekspektasi uji lokal.
PCA tetap menjelaskan 87,8% varians pada data rusak (tidak terdistorsi karena baris tidak wajar dikarantina).

Catatan: part-00003.csv dan part-00003-late.csv adalah salinan yang sama; urutan datang di Spark membuat salah satunya dilewati
(kelompok duplikat 86 = jumlah pasangan provinsi/jarak pada berkas itu). Hasilnya tetap benar karena dedup berdasarkan `batch_id`.

## Bukti (folder `evidence/`)
- `dashboard_data_quality_faulty.png`: duplikat 25, null 40, imputasi 40, karantina 15, berkas rusak 1.
- `dashboard_combined_faulty.png`, `dashboard_pca_scatter_faulty.png`, `dashboard_convergence_faulty.png`: dashboard di atas data `mbg_fault`.
- `yarn_resourcemanager_apps.png`: aplikasi MAPREDUCE `FINISHED/SUCCEEDED`; `yarn_mapreduce_counters.txt`: 4 map, 2 reduce, 10000 record masuk, 114 keluaran.
  Catatan: aplikasi yang tampil adalah job batch yang sama dijalankan ulang (`mbg_fault_batch_evidence`) karena riwayat ResourceManager hilang saat WSL dimulai ulang.
- `hdfs_namenode_browse_fault.png`, `hdfs_namenode_browse_fault_batch.png`, `hdfs_fault_listing.txt`: isi `/fault`, `/fault/batch` (4 berkas batch, output).
- `mongo_counts.txt`: jumlah dokumen per koleksi `mbg_fault` dan `mbg`.

Untuk melihat dashboard kondisi rusak: jalankan API dengan `MONGO_URI=mongodb://127.0.0.1:27018/ MONGO_DB=mbg_fault`.
