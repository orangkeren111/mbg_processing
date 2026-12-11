// Logika serving layer Lambda: jawaban akhir = batch view + speed (stream) view.
// Modul murni (tanpa akses DB) supaya mudah dites.

const AVG_FIELDS = [
  "avg_capacity_portions",
  "avg_cost_per_portion_idr",
  "avg_transit_minutes",
  "avg_distance_km",
];

function sumProtein(a = {}, b = {}) {
  const out = { ...a };
  for (const [k, v] of Object.entries(b)) out[k] = (out[k] || 0) + v;
  return out;
}

// Gabungkan dua dokumen ringkasan (batch dan stream) untuk satu (province, distance_bin).
// Rata-rata digabung berbobot jumlah baris; protein_mix dijumlahkan.
export function mergeSummaries(batch, stream) {
  const bn = batch?.kitchen_count || 0;
  const sn = stream?.kitchen_count || 0;
  const total = bn + sn;
  const merged = { kitchen_count: total, batch_count: bn, stream_count: sn };
  for (const f of AVG_FIELDS) {
    merged[f] = total ? ((batch?.[f] || 0) * bn + (stream?.[f] || 0) * sn) / total : 0;
  }
  merged.protein_mix = sumProtein(batch?.protein_mix, stream?.protein_mix);
  return merged;
}

// Gabungkan banyak dokumen (semua distance_bin) menjadi satu ringkasan per provinsi.
// Rata-rata digabung berbobot kitchen_count. Bila protein diisi, count = jumlah dapur dengan
// protein itu (dari protein_mix); rata-rata tetap rata-rata keseluruhan provinsi karena
// protein_mix hanya menyimpan jumlah, bukan rata-rata per protein.
export function mergeByProvince(batchDocs, streamDocs, protein = null) {
  const byProvince = new Map();
  const slot = (province) => {
    if (!byProvince.has(province)) {
      byProvince.set(province, {
        province,
        layers: {
          batch: { n: 0, cost: 0, count: 0 },
          stream: { n: 0, cost: 0, count: 0 },
        },
        protein_mix: {},
        geojson_name: null,
      });
    }
    return byProvince.get(province);
  };
  const add = (doc, layer) => {
    const p = slot(doc.province);
    const n = doc.kitchen_count || 0;
    const l = p.layers[layer];
    l.n += n;
    l.cost += (doc.avg_cost_per_portion_idr || 0) * n;
    l.count += protein ? doc.protein_mix?.[protein] || 0 : n;
    p.protein_mix = sumProtein(p.protein_mix, doc.protein_mix);
  };
  batchDocs.forEach((d) => add(d, "batch"));
  streamDocs.forEach((d) => add(d, "stream"));

  const round2 = (x) => Math.round(x * 100) / 100;
  const rows = [...byProvince.values()].map((p) => {
    const { batch, stream } = p.layers;
    const totalN = batch.n + stream.n;
    return {
      province: p.province,
      batch_count: batch.count,
      stream_count: stream.count,
      combined_count: batch.count + stream.count,
      batch_avg_cost: batch.n ? round2(batch.cost / batch.n) : null,
      stream_avg_cost: stream.n ? round2(stream.cost / stream.n) : null,
      combined_avg_cost: totalN ? round2((batch.cost + stream.cost) / totalN) : null,
      protein_mix: p.protein_mix,
    };
  });
  return rows.sort((a, b) => a.province.localeCompare(b.province));
}

// Ringkas data_quality_log (campuran dokumen layer etl / batch / stream) untuk tabel.
export function summarizeQuality(logs, invalidCount = 0) {
  const etl = [...logs].reverse().find((l) => l.layer === "etl") || null;
  const batch = [...logs].reverse().find((l) => l.layer === "batch") || null;
  const streamLogs = logs.filter((l) => l.layer === "stream");
  const sum = (key) => streamLogs.reduce((s, l) => s + (l[key] || 0), 0);
  const badFiles = streamLogs.filter((l) => l.event === "bad_file");
  const nullCounts = etl?.null_counts || {};
  return {
    etl: etl && {
      ts: etl.ts,
      total_raw: etl.total_raw,
      after_dedup: etl.after_dedup,
      duplicates_removed: etl.duplicates_removed,
      valid_count: etl.valid_count,
      invalid_count: etl.invalid_count,
      protein_type_imputed: etl.protein_type_imputed,
      unmapped_province_rows: etl.unmapped_province_rows,
      null_total: Object.values(nullCounts).reduce((s, v) => s + (Number(v) || 0), 0),
      null_counts: nullCounts,
      pca_explained_variance: etl.pca_explained_variance,
      pca_explained_variance_total: etl.pca_explained_variance_total,
    },
    batch: batch && { ts: batch.ts, records_upserted: batch.records_upserted },
    stream: {
      micro_batches: streamLogs.filter((l) => !l.event).length,
      records_processed: sum("records_processed"),
      duplicate_rows_skipped: sum("duplicate_rows_skipped"),
      duplicate_groups_skipped: sum("duplicate_groups_skipped"),
      bad_files: badFiles.map((l) => ({ file: l.file, reason: l.reason, ts: l.ts })),
    },
    quarantined_total: invalidCount + badFiles.length,
    invalid_records: invalidCount,
  };
}

// Ringkas status speed layer (stream) untuk tampilan Live Streaming.
// summaries: dokumen stream_province_summary (dengan history), logs: data_quality_log layer stream.
// Jumlah dapur per batch_id dihitung dari selisih kitchen_count kumulatif pada history tiap dokumen.
export function summarizeStream(summaries, logs, { totalFiles = 10, nowMs = Date.now(), runningWindowSec = 45 } = {}) {
  const perBatch = new Map();
  let totalKitchens = 0;
  let firstTs = null;
  for (const doc of summaries) {
    totalKitchens += doc.kitchen_count || 0;
    let prev = 0;
    for (const h of [...(doc.history || [])].sort((a, b) => a.batch_id - b.batch_id)) {
      perBatch.set(h.batch_id, (perBatch.get(h.batch_id) || 0) + ((h.kitchen_count || 0) - prev));
      prev = h.kitchen_count || 0;
      if (h.ts && (!firstTs || h.ts < firstTs)) firstTs = h.ts;
    }
  }
  const batches = [...perBatch.entries()].sort((a, b) => a[0] - b[0]).map(([batch_id, kitchens]) => ({ batch_id, kitchens }));

  // Hanya log dari run yang sekarang (sejak riwayat pertama); run lama dibuang.
  const runLogs = firstTs ? logs.filter((l) => l.ts >= firstTs) : [];
  const microBatches = runLogs.filter((l) => !l.event);
  const badFiles = runLogs.filter((l) => l.event === "bad_file").map((l) => ({ file: l.file, reason: l.reason, ts: l.ts }));
  const lastTs = runLogs.length ? runLogs.map((l) => l.ts).sort().at(-1) : null;
  const filesDone = batches.length;
  const ageSec = lastTs ? (nowMs - new Date(lastTs).getTime()) / 1000 : null;

  let state = "idle";
  if (filesDone >= totalFiles) state = "finished";
  else if (ageSec != null && ageSec <= runningWindowSec) state = "running";
  else if (filesDone > 0) state = "stopped";

  return {
    state,
    total_files: totalFiles,
    files_done: filesDone,
    total_kitchens: totalKitchens,
    last_update: lastTs,
    seconds_since_update: ageSec == null ? null : Math.round(ageSec),
    micro_batches: microBatches.length,
    recent_files: microBatches.slice(-5).reverse().flatMap((l) => (l.files || []).map((f) => ({ file: f, records: l.records_processed || 0, ts: l.ts }))),
    duplicate_rows_skipped: microBatches.reduce((s, l) => s + (l.duplicate_rows_skipped || 0), 0),
    duplicate_groups_skipped: microBatches.reduce((s, l) => s + (l.duplicate_groups_skipped || 0), 0),
    bad_files: badFiles,
    batches,
  };
}
