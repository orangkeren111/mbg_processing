# Dokumentasi Algoritma Pemrosesan Data MBG

Dokumen ini merangkum seluruh algoritma inti yang berjalan pada pipeline pemrosesan data Makan Bergizi Gratis (MBG), mulai dari pemrosesan awal menggunakan Apache Spark (ETL, *cleaning*, *PCA*), agregasi *MapReduce*, *batch processing*, hingga *stream processing*. Setiap algoritma disertai dengan **penjelasan**, **peranan dalam sistem**, dan **pseudocode** bergaya bahasa manusia (*natural human language*).

---

## 1. Pemrosesan Spark Pertama (ETL, Cleaning, PCA) & MapReduce

### 1A. Algoritma Data Cleaning & Augmentasi (Spark ETL)
**Sumber:** `pipeline/etl_job.py`

**Penjelasan & Peranan:**
Tahap ini adalah gerbang utama (*bronze-to-silver*) yang membaca data mentah Kaggle (26 kolom), memilih 7 kolom inti, membersihkan anomali data (spasi kosong, nilai null, duplikasi `distribution_id`, dan jarak pengiriman di luar rentang 0–100 km), serta memperkaya data dengan pemetaan nama provinsi dan fitur turunan (`cost_per_km`, `capacity_per_min`, `distance_bin`). Data yang tidak valid tidak dibuang diam-diam, melainkan dicatat beserta alasannya ke koleksi `invalid_records` di MongoDB Atlas untuk audit kualitas data.

```text
ALGORITHM Spark_ETL_Cleaning_And_Augmentation
    READ raw_csv FROM RAW_DATA_PATH USING 26-column schema
    SELECT 7 core columns (distribution_id, province, capacity, cost, transit_time, distance, protein_type)
    SET total_raw = COUNT(raw_csv)

    // 1. Standardisasi & Imputasi Nilai Kosong
    FOR EACH row IN raw_csv:
        TRIM whitespace on distribution_id, province, protein_type
        IF field is empty string:
            SET field = NULL
        IF protein_type IS NULL:
            SET protein_type_imputed = TRUE
            SET protein_type = "Unknown"
        ELSE:
            SET protein_type_imputed = FALSE
    END FOR

    // 2. Deduplikasi
    REMOVE duplicate rows BASED ON distribution_id
    SET duplicates_removed = total_raw - COUNT(deduplicated_rows)

    // 3. Validasi Rentang & Kelengkapan (Quarantine Invalid Records)
    FOR EACH row IN deduplicated_rows:
        IF any mandatory column IS NULL:
            SET reject_reason = "missing_<column_name>"
        ELSE IF delivery_distance_km < 0 OR delivery_distance_km > 100:
            SET reject_reason = "distance_out_of_range"
        ELSE:
            SET reject_reason = NULL
    END FOR

    SPLIT rows INTO:
        invalid_rows WHERE reject_reason IS NOT NULL
        valid_rows WHERE reject_reason IS NULL

    // 4. Augmentasi & Feature Engineering
    READ province_mapping FROM PROVINCE_MAPPING_PATH
    LEFT JOIN valid_rows WITH province_mapping ON province == kaggle_name

    FOR EACH row IN valid_rows:
        IF delivery_distance_km > 0:
            SET cost_per_km = raw_ingredient_cost_per_portion_idr / delivery_distance_km
        ELSE:
            SET cost_per_km = 0.0

        IF transit_time_minutes > 0:
            SET capacity_per_min = kitchen_daily_capacity_portions / transit_time_minutes
        ELSE:
            SET capacity_per_min = 0.0

        IF delivery_distance_km <= 5.0:
            SET distance_bin = "short"
        ELSE IF delivery_distance_km <= 10.0:
            SET distance_bin = "medium"
        ELSE:
            SET distance_bin = "long"
    END FOR

    RETURN valid_rows (augmented), invalid_rows
END ALGORITHM
```

---

### 1B. Algoritma Reduksi Dimensi PCA ($k=3$)
**Sumber:** `pipeline/etl_job.py`

**Penjelasan & Peranan:**
Setelah data bersih dan memiliki 6 fitur numerik (`kitchen_daily_capacity_portions`, `raw_ingredient_cost_per_portion_idr`, `delivery_distance_km`, `transit_time_minutes`, `cost_per_km`, `capacity_per_min`), Spark melatih (*fit*) pipeline *Principal Component Analysis* (PCA) satu kali saja. Pipeline ini menstandarisasi skala fitur (*StandardScaler*) lalu mereduksinya menjadi 3 komponen utama (`pc1`, `pc2`, `pc3`). Model PCA yang sudah di-*fit* disimpan ke HDFS agar dapat dipakai ulang secara konsisten oleh *stream processing*, sedangkan hasil transformasi data ditulis ke HDFS (Parquet & CSV 8 kolom) dan MongoDB Atlas (`pca_kitchens`, `invalid_records`, `data_quality_log`).

```text
ALGORITHM Spark_PCA_Pipeline
    DEFINE feature_columns = [capacity, cost, distance, transit_time, cost_per_km, capacity_per_min]

    // 1. Susun Pipeline MLlib
    CREATE VectorAssembler(input = feature_columns, output = "features_raw")
    CREATE StandardScaler(input = "features_raw", output = "features_scaled", withMean = TRUE, withStd = TRUE)
    CREATE PCA(k = 3, input = "features_scaled", output = "pca_features")

    // 2. Fit Model Sekali & Simpan ke HDFS
    FIT pca_model ON augmented_valid_rows
    SAVE pca_model TO HDFS (/models/pca_pipeline)

    // 3. Transformasi Data & Ekstrak Komponen Utama
    TRANSFORM augmented_valid_rows USING pca_model
    FOR EACH row IN transformed_rows:
        EXTRACT pc1 = pca_features[0]
        EXTRACT pc2 = pca_features[1]
        EXTRACT pc3 = pca_features[2]
    END FOR

    // 4. Simpan Output ke HDFS & MongoDB Atlas
    WRITE transformed_rows AS Parquet TO HDFS (/clean/cleaned.parquet)
    WRITE 8 core CSV columns (without header) TO HDFS (/clean/cleaned.csv)

    REPLACE collection "pca_kitchens" IN MongoDB WITH transformed_rows
    REPLACE collection "invalid_records" IN MongoDB WITH invalid_rows
    INSERT quality metrics & PCA explained variance INTO "data_quality_log" IN MongoDB
END ALGORITHM
```

---

### 1C. Algoritma Agregasi MapReduce (Hadoop Streaming)
**Sumber:** `pipeline/mapper.py` dan `pipeline/reducer.py`

**Penjelasan & Peranan:**
MapReduce bertugas melakukan agregasi *batch* skala besar di atas HDFS/YARN. **Mapper** membaca baris CSV 8 kolom, memvalidasi tipe numerik, lalu memancarkan pasangan *key-value* dengan kunci gabungan `province|distance_bin`. **Reducer** menerima data yang sudah dikelompokkan dan diurutkan berdasarkan kunci oleh Hadoop, lalu menghitung rata-rata kapasitas, biaya, waktu transit, jarak, serta distribusi jenis protein (`protein_mix`) untuk setiap kombinasi provinsi dan kategori jarak.

```text
ALGORITHM MapReduce_Mapper
    LOOP FOR EACH raw_line FROM standard_input:
        TRIM whitespace from raw_line
        IF raw_line IS empty:
            CONTINUE

        SPLIT raw_line BY "," INTO fields
        IF LENGTH(fields) != 8:
            WRITE error to stderr
            CONTINUE

        EXTRACT (_, province, distance_bin, capacity, cost, transit, distance, protein_type) = fields
        TRY:
            CONVERT capacity, cost, transit, distance TO float
        CATCH ValueError:
            WRITE error to stderr
            CONTINUE

        SET key = province + "|" + distance_bin
        SET value = "1\t" + capacity + "\t" + cost + "\t" + transit + "\t" + distance + "\t" + protein_type
        WRITE(key + "\t" + value)
    END LOOP
END ALGORITHM
```

```text
ALGORITHM MapReduce_Reducer
    SET current_key = NULL
    SET count = 0
    SET sums = [0.0, 0.0, 0.0, 0.0]   // [capacity, cost, transit, distance]
    SET protein_mix = empty dictionary

    LOOP FOR EACH raw_line FROM standard_input:
        SPLIT raw_line BY "\t" INTO parts
        IF LENGTH(parts) != 7:
            CONTINUE

        EXTRACT (key, cnt, cap, cost, transit, dist, protein) = parts

        // Jika kunci berubah, keluarkan hasil agregasi kunci sebelumnya
        IF current_key IS NOT NULL AND key != current_key:
            CALL Emit_Summary(current_key, count, sums, protein_mix)
            RESET count = 0, sums = [0.0, 0.0, 0.0, 0.0], protein_mix = empty dictionary

        SET current_key = key
        SET count = count + INT(cnt)
        SET sums[0] = sums[0] + FLOAT(cap)
        SET sums[1] = sums[1] + FLOAT(cost)
        SET sums[2] = sums[2] + FLOAT(transit)
        SET sums[3] = sums[3] + FLOAT(dist)
        INCREMENT protein_mix[protein] BY 1
    END LOOP

    IF current_key IS NOT NULL AND count > 0:
        CALL Emit_Summary(current_key, count, sums, protein_mix)

    PROCEDURE Emit_Summary(key, count, sums, protein_mix):
        COMPUTE averages: sums[0..3] / count (rounded to 2 decimals)
        FORMAT payload AS JSON {kitchen_count, avg_capacity, avg_cost, avg_transit, avg_distance, protein_mix}
        WRITE(key + "\t" + payload)
    END PROCEDURE
END ALGORITHM
```

---

## 2. Batch Processing

### 2A. Algoritma Pemisahan Deterministik Batch vs. Stream
**Sumber:** `pipeline/split_batch_stream.py`

**Penjelasan & Peranan:**
Sebelum *batch* dan *stream* dijalankan, data bersih dari HDFS (`/clean/cleaned.csv`) harus dibagi secara adil dan deterministik (selalu menghasilkan pembagian yang sama setiap kali dijalankan). Algoritma ini mengurutkan seluruh baris berdasarkan *hash* SHA-256 dari `distribution_id` dengan *seed* tetap (`mbg_seed_42`), lalu mengambil 10.000 baris pertama untuk **jalur Batch** (dipecah menjadi 4 berkas di HDFS `/batch/`) dan 3.000 baris berikutnya untuk **jalur Stream** (dipecah menjadi 10 berkas di `data/staging/replay_staging/`).

```text
ALGORITHM Deterministic_Batch_Stream_Split
    READ all non-empty lines FROM HDFS (/clean/cleaned.csv/part-*.csv)

    // Urutkan secara deterministik menggunakan SHA-256
    FOR EACH line IN lines:
        EXTRACT distribution_id = first column of line
        COMPUTE sort_key = SHA256("mbg_seed_42:" + distribution_id)
    END FOR
    SORT lines BY sort_key ASCENDING

    SET batch_lines = first 10,000 lines
    SET stream_lines = next 3,000 lines (index 10,000 to 13,000)

    // Bersihkan direktori sisa eksekusi sebelumnya
    RESET local directories (replay_staging, stream_input, bad_files, batch_tmp)
    REMOVE old HDFS directories (/batch/output, /batch/part-*.csv)

    // Tulis & unggah berkas Batch (4 bagian)
    SPLIT batch_lines INTO 4 equal files (part-00000.csv .. part-00003.csv)
    UPLOAD batch files TO HDFS (/batch/)

    // Tulis berkas Stream Staging (10 bagian)
    SPLIT stream_lines INTO 10 equal files (part-00001.csv .. part-00010.csv)
    SAVE stream files TO local staging directory (data/staging/replay_staging/)
END ALGORITHM
```

---

### 2B. Algoritma Pemuatan Hasil Batch ke MongoDB Atlas
**Sumber:** `pipeline/load_batch_to_atlas.py`

**Penjelasan & Peranan:**
Setelah Hadoop MapReduce selesai menghitung agregasi *batch* dan menyimpannya di HDFS (`/batch/output/part-*`), skrip ini menggunakan Spark untuk membaca hasil teks tersebut, mem-*parsing* JSON ringkasan per `(province, distance_bin)`, dan melakukan operasi *upsert* massal (*bulk write*) ke koleksi `batch_province_summary` di MongoDB Atlas. Koleksi ini menjadi acuan (*ground truth* / *batch layer*) pada arsitektur Lambda.

```text
ALGORITHM Load_Batch_To_Atlas
    READ all lines FROM HDFS (/batch/output/part-*) USING SparkContext
    INITIALIZE bulk_operations = empty list

    FOR EACH line IN lines:
        IF line IS empty OR "\t" NOT IN line:
            CONTINUE

        SPLIT line BY "\t" INTO (key, json_str)
        PARSE json_str INTO doc
        SPLIT key BY "|" INTO (province, distance_bin)

        SET doc_id = REPLACE("|" WITH "__" IN key)
        UPDATE doc WITH {_id: doc_id, province: province, distance_bin: distance_bin, layer: "batch"}

        ADD UpsertOperation(filter = {_id: doc_id}, update = {$set: doc}) TO bulk_operations
    END FOR

    IF bulk_operations IS NOT EMPTY:
        EXECUTE bulk_write(bulk_operations) ON MongoDB collection "batch_province_summary"

    INSERT batch completion log INTO MongoDB collection "data_quality_log"
END ALGORITHM
```

---

## 3. Stream Processing (Speed Layer)

### 3A. Algoritma Feeder & Validasi Schema Drift
**Sumber:** `pipeline/streaming_job.py` (`validate_file`, `feeder_loop`)

**Penjelasan & Peranan:**
Untuk mensimulasikan aliran data *real-time*, sebuah *thread* **feeder** memindahkan satu berkas per interval waktu dari `replay_staging/` ke `stream_input/` yang dipantau oleh Spark Structured Streaming. Sebelum dipindahkan, setiap berkas diperiksa oleh `validate_file` untuk mendeteksi *schema drift* atau kerusakan data (jumlah kolom bukan 8, nilai kosong, `distance_bin` tidak valid, nilai non-numerik, atau jarak di luar 0–100 km). Berkas yang rusak langsung dikarantina ke `bad_files/` dan dicatat ke `data_quality_log` agar tidak merusak *stream*.

```text
ALGORITHM Stream_Feeder_And_Validation
    LOOP WHILE files exist IN replay_staging/:
        WAIT interval_sec seconds
        PICK oldest file (fpath) FROM replay_staging/

        CALL is_valid, reason = Validate_File(fpath)
        IF is_valid IS TRUE:
            MOVE fpath TO stream_input/ (atomic rename)
        ELSE:
            MOVE fpath TO bad_files/ (quarantine)
            INSERT bad_file event (file, reason, timestamp) INTO MongoDB "data_quality_log"
    END LOOP

    PROCEDURE Validate_File(fpath):
        READ all non-empty CSV rows FROM fpath
        IF file unreadable OR empty:
            RETURN (FALSE, "unreadable or empty")

        FOR EACH row IN rows:
            IF LENGTH(row) != 8:
                RETURN (FALSE, "expected 8 columns")
            IF distribution_id, province, OR protein_type IS empty:
                RETURN (FALSE, "empty mandatory string")
            IF distance_bin NOT IN {"short", "medium", "long"}:
                RETURN (FALSE, "invalid distance_bin")
            IF capacity NOT integer OR (cost, transit, distance) NOT valid finite floats:
                RETURN (FALSE, "non-numeric or NaN/Inf")
            IF distance < 0 OR distance > 100:
                RETURN (FALSE, "distance out of range")
        END FOR

        RETURN (TRUE, "")
    END PROCEDURE
END ALGORITHM
```

---

### 3B. Algoritma Micro-Batch Scoring (PCA) & Idempotent Incremental Merge
**Sumber:** `pipeline/streaming_job.py` (`make_process_batch`, `merge_summary`)

**Penjelasan & Peranan:**
Setiap kali berkas baru masuk ke `stream_input/`, Spark Structured Streaming memicu fungsi `process_batch` (*micro-batch*). Di dalamnya, data dihitung fitur turunannya lalu ditransformasikan menggunakan **model PCA yang sudah di-fit pada tahap ETL**. Hasilnya kemudian dikelompokkan berdasarkan `(province, distance_bin, batch_id)` dan digabungkan secara inkremental ke koleksi `stream_province_summary` di MongoDB Atlas. Proses penggabungan ini bersifat **idempoten** (memeriksa `processed_batch_ids`) sehingga jika ada berkas yang terkirim ganda atau terlambat, datanya tidak akan terhitung dua kali.

```text
ALGORITHM Stream_MicroBatch_Scoring_And_Merge
    LOAD pre-fitted pca_model FROM HDFS (/models/pca_pipeline)

    ON EACH micro_batch (batch_df) FROM stream_input/:
        IF batch_df IS empty:
            RETURN

        // 1. Hitung Fitur Turunan & Skor PCA
        COMPUTE cost_per_km AND capacity_per_min ON batch_df
        TRANSFORM batch_df USING pca_model TO GET pc1, pc2, pc3

        // 2. Deduplikasi Berkas Ganda dalam Micro-Batch yang Sama
        FOR EACH row IN scored_rows:
            EXTRACT batch_id FROM filename (e.g., "part-00001.csv" -> 1)
            IF filename != canonical_file[batch_id]:
                SKIP row (duplicate file)
        END FOR

        // 3. Kelompokkan & Urutkan berdasarkan batch_id
        GROUP valid_rows BY (province, distance_bin, batch_id)
        SORT groups BY batch_id ASCENDING

        // 4. Gabungkan Secara Inkremental & Idempoten ke MongoDB
        FOR EACH (province, distance_bin, b_id), group_rows IN groups:
            SET doc_id = province + "__" + distance_bin
            FETCH existing document FROM MongoDB "stream_province_summary" WHERE _id == doc_id

            IF existing EXISTS AND b_id IN existing.processed_batch_ids:
                SKIP group (idempotent: already processed)

            COMPUTE batch averages (avg_capacity, avg_cost, avg_transit, avg_distance, avg_pc1..3)
            COMPUTE batch protein_mix counts
            SET n = COUNT(group_rows)

            IF existing EXISTS:
                SET combined_count = existing.kitchen_count + n
                FOR EACH avg_metric:
                    SET merged_metric = (existing[avg_metric] * existing.kitchen_count + new[avg_metric] * n) / combined_count
                MERGE protein_mix counts
            ELSE:
                SET combined_count = n
                SET merged_metrics = new averages

            UPSERT merged_metrics, combined_count, AND APPEND b_id TO processed_batch_ids IN "stream_province_summary"
        END FOR
    END ON
END ALGORITHM
```
