# Changelog

## 2026-12-11 — orkestrasi Luigi menggantikan Oozie

- Baru: `pipeline/luigi_pipeline.py`, 5 task berantai (`EtlTask` → `SplitTask` →
  `BatchMapReduceTask` → `LoadBatchTask` → `StreamingTask`) + wrapper `MbgPipeline`.
  Penanda selesai di `luigi_markers/<run-id>/`, log per tahap di `logs/luigi/`.
- `StreamingTask` membuat ulang berkas replay (split deterministik) bila `replay_staging/`
  sudah kosong, karena `streaming_job.py` mengonsumsi berkas tersebut. Tanpa ini, mengulang
  hanya tahap streaming menghasilkan `stream_province_summary` kosong.
- `pipeline/requirements.txt`: tambah `luigi`. `.gitignore`: `luigi_markers/`, `logs/`.
- Diuji di WSL (Hadoop 3.4.3, PySpark 3.5.10, MongoDB lokal): run penuh 6/6 task sukses
  (~4,7 menit); rerun dengan run-id sama melewati semua task; hapus penanda tahap 4–5 →
  hanya tahap 4–5 yang jalan. Hasil: `pca_kitchens` 13000, `batch_province_summary` 114,
  `stream_province_summary` 114.
- `README.md`, `BRIEF.md`: bagian Oozie diganti Luigi; `pipeline/oozie/` disimpan sebagai arsip.

### Run end-to-end pertama yang lengkap (laptop Windows + WSL)
- Seluruh pipeline berhasil dijalankan dari data mentah sampai dashboard. Rincian lingkungan,
  durasi tiap tahap, angka hasil, dan catatan untuk tim ada di `docs/run_report_2026-12-11.md`.
- Ringkas: 6/6 task Luigi sukses (± 4,8 menit); `pca_kitchens` 13.000, `batch_province_summary` 114,
  `stream_province_summary` 114; dashboard tampil normal di `localhost:5173`.
- Catatan lingkungan yang berbeda dari README lama: dataset diunduh dari Kaggle
  (`luthfimuthathohirin/indonesia-makan-bergizi-gratis-mbg-telemetry`), Spark berasal dari paket pip
  `pyspark` (jadi `SPARK_HOME` = folder paket, bukan `~/spark`), dan serving layer memakai mongod
  lokal `127.0.0.1:27018` karena kredensial Atlas tidak tersedia.
- Keterbatasan: job MapReduce berjalan sebagai `job_local...` (LocalJobRunner), bukan di YARN,
  sehingga bukti paralelisme dari YARN UI belum bisa diambil. Counter tetap menunjukkan 4 map + 2 reduce.

## 2026-12-10 — verifikasi pipeline di WSL (YARN + MongoDB)

### Perbaikan bug
- `pipeline/etl_job.py`, `load_batch_to_atlas.py`, `streaming_job.py`: default `HDFS_BASE`
  dari `"hdfs://"` menjadi `""`. `.rstrip("/")` memotong `hdfs://` menjadi `hdfs:`, sehingga
  path menjadi `hdfs:/models/...` dan Spark error `Incomplete HDFS URI, no host`.
  Dengan default kosong, path (`/clean/...`, `/models/...`, `/batch/output/...`,
  `/checkpoints/stream`) dibaca lewat `fs.defaultFS`. Override `file:///...` tetap berlaku.
- `README.md`, `BRIEF.md`, `pipeline/oozie/run_step.sh`: `-D mapreduce.job.reduces=2`
  dipindah ke depan `-files`/`-mapper`. Opsi generik Hadoop harus sebelum opsi streaming,
  kalau tidak muncul `Unrecognized option: -D`.
- Nama jar Hadoop Streaming memakai glob `hadoop-streaming-*.jar` (jar bawaan berversi,
  mis. `hadoop-streaming-3.4.1.jar`).
- `.gitattributes`: `*.sh text eol=lf` agar skrip shell tidak berakhir baris CRLF di Windows.

### Dokumentasi setup (README)
- Venv memakai Python 3.12 (PySpark 3.5 tidak cocok dengan Python 3.14).
- Environment Hadoop/Spark, termasuk `HADOOP_CONF_DIR` (wajib agar Spark membaca `fs.defaultFS`).
- HDFS/YARN harus dinyalakan di sesi WSL yang sama dengan pipeline (proses mati saat sesi ditutup).

### Hasil uji (WSL Ubuntu, Hadoop 3.4.1, Spark 3.5, JDK 11)
- YARN aktif (mapred-site.xml dan yarn-site.xml sesuai USER_SETUP B.2). Job streaming tampil
  sebagai aplikasi YARN: 4 map, 2 reduce, 10.000 record masuk, 114 baris keluar.
- Pipeline penuh `run_step.sh` etl, split, batch, load, stream (DEMO_MODE=1) selesai ke
  MongoDB Atlas. Koleksi di db `mbg`: `pca_kitchens` 13.000, `batch_province_summary` 114,
  `stream_province_summary` 114, `data_quality_log` 12. `invalid_records` kosong karena data
  bersih tidak menghasilkan baris invalid.

### Oozie
- Oozie sudah pensiun (Apache Attic, 2025). Rilis terakhir 5.2.1 dibangun untuk Hadoop 2.x.
- Build 5.2.1 dengan `-Dhadoop.version=3.4.1` (JDK 8, Maven 3.9) gagal di modul
  `oozie-fluent-job-api`: `jax-maven-plugin:0.1.6:xjc` tidak bisa membaca descriptor
  `org.glassfish.jaxb:txw2:2.4.0-b180608.0325`.
- Alternatif orkestrasi (mis. Apache Airflow) masih dibahas bersama tim; belum diputuskan.

## 2026-12-10 — perubahan dari kerangka awal (`3ec80a8`)
- Skema baca CSV diganti: file Kaggle punya 26 kolom, skema awal hanya 7 kolom dengan urutan
  berbeda. Spark memetakan skema berdasarkan posisi, jadi kolom teks terbaca sebagai angka.
- Path data lokal memakai `file://` agar tidak terbaca sebagai HDFS saat `fs.defaultFS` HDFS.
- Cleaning diperluas (trim, string kosong jadi null, imputasi `protein_type`, validasi jarak),
  streaming dengan penanganan berkas rusak (`bad_files/`) dan data telat, serta
  `scripts/inject_faults.py` untuk skenario Bab 7.
- Workflow Oozie ditulis ulang dengan `run_step.sh` (skrip dijalankan dari folder repo di WSL).

## 2026-12-10 — dashboard server: koneksi Atlas lewat SRV
- `presentation/server/index.js`: untuk URI `mongodb+srv://`, Node memakai DNS publik
  (default 8.8.8.8 dan 1.1.1.1, bisa diatur lewat `DNS_SERVERS`). Di laptop dengan resolver
  lokal 127.0.0.1, query SRV gagal (`querySrv ECONNREFUSED`) walau resolver Windows normal.
- Diuji: server terhubung ke Atlas dan `/api/provinces` mengembalikan daftar provinsi.

## 2026-12-10 — dashboard: perbaikan arah ring GeoJSON
- Peta choropleth tampil sebagai satu poligon raksasa. Semua 38 fitur di
  `presentation/client/public/indonesia-provinces.geojson` (dan salinan
  `data/raw/provinces.geojson`) memakai ring luar berlawanan jarum jam (konvensi RFC 7946),
  sedangkan d3-geo (react-simple-maps) mengharapkan searah jarum jam, sehingga `geoArea`
  > 2π (tiap fitur dianggap "seluruh bola kecuali provinsi").
- Semua ring dibalik urutan koordinatnya; properti (`id`, `KODE_PROV`, `PROVINSI`) dan 38 fitur
  dipertahankan. Verifikasi: `geoArea` maksimum 3,8e-3 (semua < 2π), `npm run build` sukses,
  38 path tampil di browser.

## Perbaikan zoom peta choropleth
- Choropleth.jsx: viewBox 980x400, scale 1180, tinggi otomatis agar seluruh Indonesia terlihat penuh.

## Dashboard gabungan Lambda dan kualitas data
- Server: `/api/combined?protein=` (batch + stream per provinsi, rata-rata berbobot, protein_mix dijumlahkan),
  `/api/proteins`, `/api/quality` (dari `data_quality_log` dan `invalid_records`). Logika murni di `presentation/server/lambda.js`
  dengan tes `npm test`. CORS kini menerima `http://localhost:<port>` apa pun.
- Catatan filter protein: count = jumlah dapur dengan protein itu; rata-rata biaya tetap rata-rata keseluruhan provinsi
  karena `protein_mix` hanya menyimpan jumlah.
- Client: tab "Combined (Batch + Stream)" (sumber, protein, peta, tabel terurut) dan "Data Quality"; peta dipisah ke `ChoroplethMap.jsx`.

## Skrip start_all.sh
- `scripts/start_all.sh start|stop|status`: menyalakan mongod (27018), HDFS (NameNode, DataNode), YARN (ResourceManager,
  NodeManager) secara idempoten, menunggu safe mode HDFS selesai, dan mencetak `jps`. Diuji: `start` dua kali aman.

## Tes otomatis pipeline
- `pipeline/tests/` (pytest, `requirements-dev.txt`): mapper/reducer lewat subprocess (baris rusak dilewati, protein_mix berupa jumlah),
  `validate_file`, `extract_batch_id`, `merge_summary`, `deterministic_key`, `write_chunks`. 20 tes lolos.
- Refaktor kecil `streaming_job.py`: penggabungan rata-rata berbobot dan protein_mix dikeluarkan menjadi fungsi murni `merge_summary`
  (perilaku sama); impor pyspark/pymongo dibuat lazy; nama database bisa di-override lewat `MONGO_DB` (default `mbg`).
- Diuji ulang end-to-end lokal: 2 berkas x 300 baris ke database `mbg_test` menghasilkan 600 dapur, 2 log stream; database uji dihapus.

## Fault injection nyata
- `scripts/run_fault_demo.sh`: menjalankan seluruh pipeline pada data rusak secara terisolasi (HDFS `/fault`, database `mbg_fault`).
  Override env baru: `MONGO_DB` (etl, load, streaming, server), `HDFS_BASE`/`REPLAY_STAGING_DIR`/`STREAM_INPUT_DIR`/`BAD_FILES_DIR`/`TMP_BATCH_DIR` (split), `FAULTY_CSV` (inject_faults).
- Hasil dan bukti: `docs/fault_injection_results.md` dan `evidence/`.

## Tab Live Streaming
- Server: `GET /api/stream/status?expected=10` (logika murni `summarizeStream` di `presentation/server/lambda.js`, ada tes `npm test`).
  Jumlah dapur per batch_id dihitung dari selisih `kitchen_count` kumulatif pada `history[]` tiap dokumen `stream_province_summary`
  (log stream hanya mencatat records_processed per micro-batch, tanpa pemisahan per batch_id). Status: `running` bila ada log stream
  dalam 45 detik terakhir, `finished` bila berkas diproses >= expected, `stopped` bila ada data tetapi tidak ada log baru, `idle` bila belum ada data.
  Log dari run lama diabaikan (hanya log sejak riwayat pertama run sekarang).
- Client: tab "Live Streaming" polling tiap 4 detik (interval dibersihkan saat tab ditutup, tombol Jeda), progress bar X dari 10 berkas,
  batch + stream = gabungan, bar chart per batch_id, berkas terakhir masuk dan berkas rusak.
- Diuji dengan streaming nyata (database terisolasi `mbg_live`, DEMO_MODE=1): screenshot `evidence/live_streaming_{1_start,2_mid,3_done}.png`.

## Uji Luigi di laptop jenny dan perapian
- Run end-to-end `luigi-demo-1` (WSL jenny, Hadoop 3.4.1, YARN aktif, luigid :8082) pada database `mbg_luigi` dan HDFS `/luigi`:
  6 task sukses; ETL 54,7 dtk, split 20,7, MapReduce di YARN 32,1 (4 map, 2 reduce), load 9,1, streaming 178,5. Bukti di `evidence/luigi_*` dan `evidence/yarn_from_luigi.png`.
- `luigi_pipeline.py` (perubahan minimal, default tidak berubah): path HDFS batch memakai `HDFS_BASE` (kosong = `/batch`); opsi `--fresh` menghapus
  penanda run-id; peringatan bila penanda ada tetapi `/clean/cleaned.csv` tidak ada di HDFS; docstring dijadikan raw string (SyntaxWarning `\-`).
- README: setup tidak lagi terikat path tertentu, tabel contoh lingkungan jenny vs teman, cara run terisolasi dan `--fresh`.
