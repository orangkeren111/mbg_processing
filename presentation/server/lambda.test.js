import test from "node:test";
import assert from "node:assert/strict";
import { mergeSummaries, mergeByProvince, summarizeQuality } from "./lambda.js";

const batch = { province: "A", kitchen_count: 10, avg_cost_per_portion_idr: 100, avg_capacity_portions: 50, avg_transit_minutes: 10, avg_distance_km: 5, protein_mix: { ayam: 6, ikan: 4 } };
const stream = { province: "A", kitchen_count: 30, avg_cost_per_portion_idr: 200, avg_capacity_portions: 70, avg_transit_minutes: 20, avg_distance_km: 15, protein_mix: { ayam: 10, telur: 20 } };

test("mergeSummaries: bobot rata-rata dan penjumlahan protein", () => {
  const m = mergeSummaries(batch, stream);
  assert.equal(m.kitchen_count, 40);
  assert.equal(m.avg_cost_per_portion_idr, 175);
  assert.deepEqual(m.protein_mix, { ayam: 16, ikan: 4, telur: 20 });
});

test("mergeSummaries: stream kosong sama dengan batch", () => {
  const m = mergeSummaries(batch, null);
  assert.equal(m.kitchen_count, 10);
  assert.equal(m.avg_cost_per_portion_idr, 100);
});

test("mergeByProvince: gabung batch+stream, filter protein", () => {
  const rows = mergeByProvince([batch], [stream]);
  assert.equal(rows[0].combined_count, 40);
  assert.equal(rows[0].batch_count, 10);
  assert.equal(rows[0].stream_count, 30);
  assert.equal(rows[0].combined_avg_cost, 175);
  const f = mergeByProvince([batch], [stream], "ayam");
  assert.equal(f[0].combined_count, 16);
  assert.equal(f[0].batch_count, 6);
  assert.equal(f[0].combined_avg_cost, 175);
});

test("summarizeQuality: ringkas log etl, batch, stream", () => {
  const q = summarizeQuality([
    { layer: "etl", total_raw: 13000, duplicates_removed: 5, invalid_count: 3, null_counts: { a: 2, b: 1 } },
    { layer: "batch", records_upserted: 90 },
    { layer: "stream", records_processed: 300, duplicate_rows_skipped: 2 },
    { layer: "stream", event: "bad_file", file: "part-00003.csv", reason: "x" },
  ], 3);
  assert.equal(q.etl.null_total, 3);
  assert.equal(q.stream.records_processed, 300);
  assert.equal(q.stream.bad_files.length, 1);
  assert.equal(q.quarantined_total, 4);
});
