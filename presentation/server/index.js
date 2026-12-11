import "dotenv/config";
import dns from "node:dns";
import express from "express";
import cors from "cors";
import { MongoClient } from "mongodb";
import { mergeByProvince, summarizeQuality, summarizeStream } from "./lambda.js";

const app = express();
const PORT = process.env.PORT || 3000;
const MONGO_URI = process.env.MONGO_URI;
const DB_NAME = process.env.MONGO_DB || "mbg";

if (!MONGO_URI) {
  console.error("Missing MONGO_URI environment variable");
  process.exit(1);
}

app.use(cors({ origin: /^http:\/\/localhost:\d+$/ }));
app.use(express.json());

let db;

app.get("/health", (_req, res) => {
  res.status(200).json({ status: "ok" });
});

app.get("/api/provinces", async (_req, res) => {
  try {
    const provinces = await db.collection("batch_province_summary").distinct("province");
    res.json(provinces.sort());
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/api/choropleth", async (_req, res) => {
  try {
    const grouped = await db
      .collection("batch_province_summary")
      .aggregate([
        {
          $group: {
            _id: "$province",
            kitchen_count: { $sum: "$kitchen_count" },
            avg_cost_per_portion_idr: { $avg: "$avg_cost_per_portion_idr" },
            avg_capacity_portions: { $avg: "$avg_capacity_portions" },
          },
        },
        {
          $lookup: {
            from: "pca_kitchens",
            localField: "_id",
            foreignField: "province",
            pipeline: [{ $limit: 1 }, { $project: { geojson_name: 1, province_code: 1, _id: 0 } }],
            as: "meta",
          },
        },
        {
          $project: {
            _id: 0,
            province: "$_id",
            geojson_name: { $ifNull: [{ $arrayElemAt: ["$meta.geojson_name", 0] }, "$_id"] },
            province_code: { $arrayElemAt: ["$meta.province_code", 0] },
            kitchen_count: 1,
            avg_cost_per_portion_idr: { $round: ["$avg_cost_per_portion_idr", 2] },
            avg_capacity_portions: { $round: ["$avg_capacity_portions", 2] },
          },
        },
      ])
      .toArray();
    res.json(grouped);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

async function geojsonNames() {
  const rows = await db
    .collection("pca_kitchens")
    .aggregate([{ $group: { _id: "$province", geojson_name: { $first: "$geojson_name" }, province_code: { $first: "$province_code" } } }])
    .toArray();
  return new Map(rows.map((r) => [r._id, r]));
}

// Inti Lambda: jawaban akhir = batch view + speed view, digabung per provinsi.
app.get("/api/combined", async (req, res) => {
  try {
    const protein = req.query.protein || null;
    const [batchDocs, streamDocs, names] = await Promise.all([
      db.collection("batch_province_summary").find({}).toArray(),
      db.collection("stream_province_summary").find({}, { projection: { history: 0, processed_batch_ids: 0 } }).toArray(),
      geojsonNames(),
    ]);
    const rows = mergeByProvince(batchDocs, streamDocs, protein).map((r) => ({
      ...r,
      geojson_name: names.get(r.province)?.geojson_name || r.province,
      province_code: names.get(r.province)?.province_code ?? null,
    }));
    res.json({
      protein,
      note: protein
        ? "Count = jumlah dapur dengan protein ini. Rata-rata biaya tetap rata-rata keseluruhan provinsi karena protein_mix hanya menyimpan jumlah."
        : null,
      rows,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/api/proteins", async (_req, res) => {
  try {
    const set = new Set();
    for (const coll of ["batch_province_summary", "stream_province_summary"]) {
      const docs = await db.collection(coll).find({}, { projection: { protein_mix: 1 } }).toArray();
      docs.forEach((d) => Object.keys(d.protein_mix || {}).forEach((k) => set.add(k)));
    }
    res.json([...set].sort());
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/api/quality", async (_req, res) => {
  try {
    const logs = await db.collection("data_quality_log").find({}, { projection: { _id: 0, pca_loadings: 0 } }).sort({ ts: 1 }).toArray();
    const invalid = await db
      .collection("invalid_records")
      .aggregate([{ $group: { _id: { $ifNull: ["$reject_reason", "unknown"] }, count: { $sum: 1 } } }, { $sort: { count: -1 } }])
      .toArray();
    const invalidCount = invalid.reduce((s, r) => s + r.count, 0);
    const summary = summarizeQuality(logs, invalidCount);
    summary.stream.bad_files = summary.stream.bad_files.slice(-20).reverse();
    summary.invalid_by_reason = invalid.map((r) => ({ reason: r._id, count: r.count }));
    res.json(summary);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Status speed layer untuk tampilan Live Streaming (dipoll client tiap beberapa detik).
app.get("/api/stream/status", async (req, res) => {
  try {
    const totalFiles = Number(req.query.expected) || 10;
    const [summaries, logs] = await Promise.all([
      db.collection("stream_province_summary").find({}, { projection: { kitchen_count: 1, history: 1 } }).toArray(),
      db.collection("data_quality_log").find({ layer: "stream" }, { projection: { _id: 0 } }).sort({ ts: 1 }).toArray(),
    ]);
    const batchAgg = await db
      .collection("batch_province_summary")
      .aggregate([{ $group: { _id: null, n: { $sum: "$kitchen_count" } } }])
      .toArray();
    res.json({ ...summarizeStream(summaries, logs, { totalFiles }), batch_total: batchAgg[0]?.n || 0 });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/api/scatter", async (_req, res) => {
  try {
    const docs = await db
      .collection("pca_kitchens")
      .aggregate([
        { $sample: { size: 2000 } },
        {
          $project: {
            _id: 0,
            distribution_id: 1,
            province: 1,
            distance_bin: 1,
            kitchen_daily_capacity_portions: 1,
            pc1: 1,
            pc2: 1,
            pc3: 1,
          },
        },
      ])
      .toArray();
    res.json(docs);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get("/api/convergence/:province/:bin", async (req, res) => {
  try {
    const { province, bin } = req.params;
    const docId = `${province}__${bin}`;
    const [batch, stream] = await Promise.all([
      db.collection("batch_province_summary").findOne({ _id: docId }),
      db.collection("stream_province_summary").findOne({ _id: docId }),
    ]);
    res.json({
      batch: batch || null,
      stream_history: [...(stream?.history || [])].sort((a, b) => a.batch_id - b.batch_id),
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// mongodb+srv:// butuh query DNS SRV. Resolver lokal (mis. 127.0.0.1) sering tidak
// menjawabnya (querySrv ECONNREFUSED), jadi pakai DNS publik hanya untuk URI SRV.
if (MONGO_URI.startsWith("mongodb+srv://")) {
  dns.setServers((process.env.DNS_SERVERS || "8.8.8.8,1.1.1.1").split(","));
}

MongoClient.connect(MONGO_URI)
  .then((client) => {
    db = client.db(DB_NAME);
    app.listen(PORT, () => {
      console.log(`Express server listening on http://localhost:${PORT}`);
    });
  })
  .catch((err) => {
    console.error("Failed to connect to MongoDB:", err);
    process.exit(1);
  });
