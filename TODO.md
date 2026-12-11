# TODO — MBG Processing Deliverables

> [!IMPORTANT]
> **RUN ORDER:**
> 1. Each run must only execute **5 checklist items** (no more than 5 per run).
> 2. Verify each item is done against `BRIEF.md` and mark it `[x]`.
> 3. Finish the run with a brief summary of what was completed.

---

## 1. Support Files
- [x] `pipeline/requirements.txt` (`pyspark==3.5.*`, `pymongo`, `python-dotenv`)
- [x] `pipeline/.env.example` (`MONGO_URI=`, `DEMO_MODE=0`)
- [x] `data/raw/province_mapping.template.csv` (header `kaggle_name,geojson_name,province_code`, 0 rows)
- [x] `README.md` (exact run commands: order, env vars, Oozie submit)

## 2. Pipeline Python
- [x] `pipeline/etl_job.py` (explicit StructType read, cleaning, augment, PCA k=3, write parquet/csv to HDFS & Mongo `pca_kitchens`, `data_quality_log`, `invalid_records`)
- [x] `pipeline/split_batch_stream.py` (deterministic split of `/clean/cleaned.csv` → 10k batch `/batch/part-0000{0..3}.csv` + 3k streaming `data/staging/replay_staging/part-0000{1..10}.csv`)
- [x] `pipeline/mapper.py` (stdin 8-field CSV → `province|distance_bin\t1\tcapacity\tcost\ttransit\tdistance\tprotein_type`, skip malformed to stderr)
- [x] `pipeline/reducer.py` (aggregate `kitchen_count`, averages, `protein_mix` counts → `key\t{json}`)
- [x] `pipeline/load_batch_to_atlas.py` (glob `hdfs:///batch/output/part-*`, replace `|` → `__` for `_id`, upsert `batch_province_summary` with `layer: "batch"`, log `data_quality_log`)
- [x] `pipeline/streaming_job.py` (feeder thread `replay_staging/` → `stream_input/`, `readStream` + `foreachBatch` incremental upsert to `stream_province_summary` + `$push` history, log `data_quality_log`)

## 3. Oozie Config
- [x] `pipeline/oozie/workflow.xml` (5 linear `<shell-action>` nodes, `<error to="fail"/>`, `<kill name="fail"/>`, `MONGO_URI` `<env-var>`)
- [x] `pipeline/oozie/job.properties` (`nameNode`, `jobTracker`, `oozie.wf.application.path`, `EXEC_*` paths)

## 4. Presentation — Express
- [x] `presentation/server/package.json`
- [x] `presentation/server/.env.example`
- [x] `presentation/server/index.js` (port 3000, CORS `localhost:5173`, `/api/choropleth`, `/api/scatter`, `/api/convergence/:province/:bin`, `/api/provinces`, `/health`)

## 5. Presentation — React
- [x] `presentation/client/package.json`
- [x] `presentation/client/vite.config.js`
- [x] `presentation/client/index.html`
- [x] `presentation/client/src/main.jsx`
- [x] `presentation/client/src/App.jsx`
- [x] `presentation/client/src/api.js`
- [x] `presentation/client/src/views/Choropleth.jsx` (`react-simple-maps`, join via `geojson_name`, color by `kitchen_count`, tooltip)
- [x] `presentation/client/src/views/ScatterPCA.jsx` (`recharts`, `x=pc1`, `y=pc2`, `color=province`, `size=kitchen_daily_capacity_portions`, quadrant labels)
- [x] `presentation/client/src/views/Convergence.jsx` (`recharts`, province+bin selector, `stream_history[].avg_cost` line + `batch.avg_cost` reference line, X-axis `batch_id` 1..10)

---
## 6. Perbaikan lanjutan (Fase 0-2)
- [x] `.gitignore`, `data/raw/province_mapping.csv` (draf 38 baris, perlu diperiksa tim), GeoJSON provinsi
- [x] `etl_job.py`: skema 26 kolom, path `file://`, imputasi protein_type, log duplikat/unmapped/varians PCA (diuji lokal pada data asli: 13.000 baris, varians 3 PC = 87,8%)
- [x] `split_batch_stream.py`: path repo-relatif, bersihkan sisa run
- [x] `streaming_job.py`: PCA tersimpan dipakai di micro-batch, upsert idempoten, validasi schema drift ke `bad_files/`, berhenti otomatis
- [x] ~~Oozie: `run_step.sh` + workflow 5 aksi~~ — dibatalkan, build Oozie gagal untuk Hadoop 3; `pipeline/oozie/` jadi arsip
- [x] Orkestrasi Luigi: `pipeline/luigi_pipeline.py` (5 task + wrapper, marker `luigi_markers/<run-id>/`, rerun melewati task selesai)
- [x] `scripts/inject_faults.py` (diuji lokal untuk 5 skenario)
- [x] Jalankan end-to-end di WSL (Hadoop + MongoDB lokal) — sukses 11 Des 2026, lihat `docs/run_report_2026-12-11.md`
- [x] MapReduce di YARN lewat Luigi (laptop jenny): `evidence/yarn_from_luigi.png`, 4 map + 2 reduce
- [ ] Jalankan ulang tahap load & stream dengan `MONGO_URI` Atlas, lalu ambil screenshot jumlah koleksi
- [x] Screenshot UI Luigi sebagai pengganti bukti Oozie: `evidence/luigi_ui_task_list.png`, `evidence/luigi_ui_task_graph.png`
- [ ] Diagram arsitektur, spesifikasi data, dokumen algoritma; isi slide 8 dan 10
