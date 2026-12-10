import React, { useEffect, useState } from "react";
import { getQuality } from "../api.js";

const fmt = (v) => (v == null ? "-" : Number(v).toLocaleString("id-ID"));

function Card({ label, value }) {
  return (
    <div style={{ border: "1px solid #e2e8f0", borderRadius: 8, padding: 14, minWidth: 150 }}>
      <div style={{ fontSize: 12, color: "#64748b" }}>{label}</div>
      <div style={{ fontSize: 24, fontWeight: 600 }}>{value}</div>
    </div>
  );
}

function Table({ title, head, rows, empty }) {
  return (
    <div style={{ flex: 1, minWidth: 300 }}>
      <h3 style={{ marginBottom: 8 }}>{title}</h3>
      {rows.length === 0 ? (
        <p style={{ color: "#64748b" }}>{empty}</p>
      ) : (
        <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 14 }}>
          <thead>
            <tr>{head.map((h) => <th key={h} style={{ textAlign: "left", padding: 8, borderBottom: "2px solid #e2e8f0" }}>{h}</th>)}</tr>
          </thead>
          <tbody>
            {rows.map((r, i) => (
              <tr key={i}>{r.map((c, j) => <td key={j} style={{ padding: 8, borderBottom: "1px solid #f1f5f9" }}>{c}</td>)}</tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

export default function Quality() {
  const [q, setQ] = useState(null);
  const [error, setError] = useState("");

  useEffect(() => {
    getQuality().then(setQ).catch((e) => setError(e.message));
  }, []);

  if (error) return <p style={{ color: "#dc2626" }}>{error}</p>;
  if (!q) return <p>Loading...</p>;

  const etl = q.etl || {};
  const variance = etl.pca_explained_variance_total;
  const nullRows = Object.entries(etl.null_counts || {}).map(([k, v]) => [k, fmt(v)]);

  return (
    <div>
      <h2 style={{ marginTop: 0 }}>Data Quality</h2>
      <div style={{ display: "flex", gap: 12, flexWrap: "wrap", marginBottom: 20 }}>
        <Card label="Total raw rows" value={fmt(etl.total_raw)} />
        <Card label="Duplikat dibuang (ETL)" value={fmt(etl.duplicates_removed)} />
        <Card label="Null (semua kolom)" value={fmt(etl.null_total)} />
        <Card label="Protein diimputasi" value={fmt(etl.protein_type_imputed)} />
        <Card label="Dikarantina (invalid)" value={fmt(q.invalid_records)} />
        <Card label="Berkas rusak (stream)" value={fmt(q.stream.bad_files.length)} />
        <Card label="Duplikat stream dilewati" value={fmt(q.stream.duplicate_rows_skipped)} />
        <Card label="Varians PCA (3 PC)" value={variance == null ? "-" : `${(variance * 100).toFixed(1)}%`} />
      </div>
      <div style={{ display: "flex", gap: 24, flexWrap: "wrap" }}>
        <Table title="Null per kolom" head={["Kolom", "Null"]} rows={nullRows} empty="Belum ada log ETL." />
        <Table
          title="Karantina per alasan"
          head={["Alasan", "Jumlah"]}
          rows={q.invalid_by_reason.map((r) => [r.reason, fmt(r.count)])}
          empty="Tidak ada record yang dikarantina."
        />
        <Table
          title="Berkas rusak"
          head={["Berkas", "Alasan", "Waktu"]}
          rows={q.stream.bad_files.map((f) => [f.file, f.reason, f.ts])}
          empty="Tidak ada berkas rusak."
        />
      </div>
    </div>
  );
}
