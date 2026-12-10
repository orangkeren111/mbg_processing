import "dotenv/config";
import dns from "node:dns";
import express from "express";
import cors from "cors";
import { MongoClient } from "mongodb";

const app = express();
const PORT = process.env.PORT || 3000;
const MONGO_URI = process.env.MONGO_URI;
const DB_NAME = "mbg";

if (!MONGO_URI) {
  console.error("Missing MONGO_URI environment variable");
  process.exit(1);
}

app.use(cors({ origin: "http://localhost:5173" }));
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
