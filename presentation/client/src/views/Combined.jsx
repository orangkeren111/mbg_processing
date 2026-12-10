import React, { useEffect, useMemo, useState } from "react";
import { getCombined, getProteins } from "../api.js";
import ChoroplethMap from "./ChoroplethMap.jsx";

const SOURCES = [
  { id: "combined", label: "Combined (Batch + Stream)", count: "combined_count", cost: "combined_avg_cost" },
  { id: "batch", label: "Batch", count: "batch_count", cost: "batch_avg_cost" },
  { id: "stream", label: "Stream", count: "stream_count", cost: "stream_avg_cost" },
];

const fmt = (v) => (v == null ? "-" : Number(v).toLocaleString("id-ID", { maximumFractionDigits: 2 }));
const selectStyle = { padding: "6px 10px", borderRadius: 6, border: "1px solid #cbd5e1" };

export default function Combined() {
  const [source, setSource] = useState("combined");
  const [protein, setProtein] = useState("");
  const [proteins, setProteins] = useState([]);
  const [data, setData] = useState({ rows: [], note: null });
  const [sort, setSort] = useState({ key: "combined_count", dir: -1 });
  const [error, setError] = useState("");

  useEffect(() => {
    getProteins().then(setProteins).catch((e) => setError(e.message));
  }, []);

  useEffect(() => {
    getCombined(protein).then(setData).catch((e) => setError(e.message));
  }, [protein]);

  const src = SOURCES.find((s) => s.id === source);

  const items = useMemo(
    () =>
      data.rows.map((r) => ({
        geojson_name: r.geojson_name,
        count: r[src.count],
        avgCost: r[src.cost] ?? "-",
        extra: `Batch ${r.batch_count} + Stream ${r.stream_count} = ${r.combined_count}`,
      })),
    [data, src]
  );

  const sorted = useMemo(() => {
    const rows = [...data.rows];
    rows.sort((a, b) => {
      const x = a[sort.key];
      const y = b[sort.key];
      if (typeof x === "string") return sort.dir * x.localeCompare(y);
      return sort.dir * ((x ?? -Infinity) - (y ?? -Infinity));
    });
    return rows;
  }, [data, sort]);

  const totals = data.rows.reduce(
    (t, r) => ({ b: t.b + r.batch_count, s: t.s + r.stream_count }),
    { b: 0, s: 0 }
  );

  const columns = [
    { key: "province", label: "Provinsi" },
    { key: "batch_count", label: "Batch" },
    { key: "stream_count", label: "Stream" },
    { key: "combined_count", label: "Combined" },
    { key: "combined_avg_cost", label: "Avg cost (IDR)" },
  ];

  if (error) return <p style={{ color: "#dc2626" }}>{error}</p>;

  return (
    <div>
      <h2 style={{ marginTop: 0 }}>Lambda Serving View: Batch + Stream</h2>
      <p style={{ color: "#475569", marginTop: 0 }}>
        Jawaban akhir = hasil batch (Hadoop MapReduce) + hasil stream (Spark Streaming). Total: batch {totals.b} + stream{" "}
        {totals.s} = {totals.b + totals.s} dapur.
      </p>
      <div style={{ display: "flex", gap: 12, marginBottom: 12, flexWrap: "wrap" }}>
        <label>
          Sumber{" "}
          <select value={source} onChange={(e) => setSource(e.target.value)} style={selectStyle}>
            {SOURCES.map((s) => <option key={s.id} value={s.id}>{s.label}</option>)}
          </select>
        </label>
        <label>
          Protein{" "}
          <select value={protein} onChange={(e) => setProtein(e.target.value)} style={selectStyle}>
            <option value="">Semua</option>
            {proteins.map((p) => <option key={p} value={p}>{p}</option>)}
          </select>
        </label>
      </div>
      {data.note && <p style={{ color: "#b45309", fontSize: 13 }}>{data.note}</p>}

      <ChoroplethMap items={items} countLabel={protein ? `Kitchens (${protein})` : "Kitchens"} />

      <table style={{ width: "100%", borderCollapse: "collapse", marginTop: 16, fontSize: 14 }}>
        <thead>
          <tr>
            {columns.map((c) => (
              <th
                key={c.key}
                onClick={() => setSort((s) => ({ key: c.key, dir: s.key === c.key ? -s.dir : -1 }))}
                style={{ textAlign: c.key === "province" ? "left" : "right", padding: 8, borderBottom: "2px solid #e2e8f0", cursor: "pointer" }}
              >
                {c.label}{sort.key === c.key ? (sort.dir > 0 ? " ▲" : " ▼") : ""}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {sorted.map((r) => (
            <tr key={r.province}>
              <td style={{ padding: 8, borderBottom: "1px solid #f1f5f9" }}>{r.province}</td>
              {columns.slice(1).map((c) => (
                <td key={c.key} style={{ padding: 8, textAlign: "right", borderBottom: "1px solid #f1f5f9" }}>{fmt(r[c.key])}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
