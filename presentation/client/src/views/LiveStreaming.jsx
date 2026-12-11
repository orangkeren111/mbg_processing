import React, { useEffect, useState } from "react";
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { getStreamStatus } from "../api.js";

const POLL_MS = 4000;
const STATE = {
  running: { label: "Berjalan", color: "#16a34a" },
  finished: { label: "Selesai", color: "#2563eb" },
  stopped: { label: "Berhenti sebelum selesai", color: "#d97706" },
  idle: { label: "Belum ada data stream", color: "#64748b" },
};

function Card({ label, value }) {
  return (
    <div style={{ border: "1px solid #e2e8f0", borderRadius: 8, padding: 14, minWidth: 150 }}>
      <div style={{ fontSize: 12, color: "#64748b" }}>{label}</div>
      <div style={{ fontSize: 24, fontWeight: 600 }}>{value}</div>
    </div>
  );
}

export default function LiveStreaming() {
  const [s, setS] = useState(null);
  const [error, setError] = useState("");
  const [updatedAt, setUpdatedAt] = useState(null);
  const [paused, setPaused] = useState(false);

  useEffect(() => {
    if (paused) return undefined;
    let alive = true;
    const tick = () =>
      getStreamStatus()
        .then((d) => { if (alive) { setS(d); setError(""); setUpdatedAt(new Date()); } })
        .catch((e) => alive && setError(e.message));
    tick();
    const id = setInterval(tick, POLL_MS);
    return () => { alive = false; clearInterval(id); };
  }, [paused]);

  if (!s) return <p>{error || "Loading..."}</p>;

  const st = STATE[s.state] || STATE.idle;
  const pct = Math.min(100, Math.round((s.files_done / s.total_files) * 100));

  return (
    <div>
      <div style={{ display: "flex", alignItems: "center", gap: 12, marginBottom: 8 }}>
        <h2 style={{ margin: 0 }}>Live Streaming (Speed Layer)</h2>
        <button onClick={() => setPaused((p) => !p)} style={{ padding: "4px 12px", borderRadius: 6, border: "1px solid #cbd5e1", background: "#fff", cursor: "pointer" }}>
          {paused ? "Lanjutkan" : "Jeda"}
        </button>
        <span style={{ background: st.color, color: "#fff", borderRadius: 999, padding: "2px 12px", fontSize: 13 }}>
          {s.state === "running" ? "● " : ""}{st.label}
        </span>
      </div>
      <p style={{ color: "#64748b", marginTop: 0, fontSize: 13 }}>
        Diperbarui otomatis tiap {POLL_MS / 1000} detik{updatedAt ? `, terakhir ${updatedAt.toLocaleTimeString("id-ID")}` : ""}.
        {error && <span style={{ color: "#dc2626" }}> Gagal memuat: {error}</span>}
      </p>

      <div style={{ background: "#e2e8f0", borderRadius: 6, height: 14, overflow: "hidden", marginBottom: 6 }}>
        <div style={{ width: `${pct}%`, height: "100%", background: st.color, transition: "width 0.5s" }} />
      </div>
      <p style={{ marginTop: 0 }}>Berkas diproses: {s.files_done} dari {s.total_files} ({pct}%)</p>

      <div style={{ display: "flex", gap: 12, flexWrap: "wrap", marginBottom: 20 }}>
        <Card label="Dapur stream" value={s.total_kitchens.toLocaleString("id-ID")} />
        <Card label="Batch + Stream" value={`${s.batch_total.toLocaleString("id-ID")} + ${s.total_kitchens.toLocaleString("id-ID")} = ${(s.batch_total + s.total_kitchens).toLocaleString("id-ID")}`} />
        <Card label="Micro-batch" value={s.micro_batches} />
        <Card label="Duplikat dilewati" value={s.duplicate_rows_skipped + s.duplicate_groups_skipped} />
        <Card label="Berkas rusak" value={s.bad_files.length} />
        <Card label="Update terakhir" value={s.seconds_since_update == null ? "-" : `${s.seconds_since_update} dtk lalu`} />
      </div>

      <h3 style={{ marginBottom: 8 }}>Dapur per batch_id</h3>
      <div style={{ width: "100%", height: 260 }}>
        <ResponsiveContainer>
          <BarChart data={s.batches}>
            <CartesianGrid strokeDasharray="3 3" />
            <XAxis dataKey="batch_id" />
            <YAxis />
            <Tooltip />
            <Bar dataKey="kitchens" fill="#2563eb" isAnimationActive={false} />
          </BarChart>
        </ResponsiveContainer>
      </div>

      {s.recent_files.length > 0 && (
        <p style={{ fontSize: 13, color: "#475569" }}>
          Berkas terakhir masuk: {s.recent_files.map((f) => `${f.file} (${f.records})`).join(", ")}
        </p>
      )}
      {s.bad_files.length > 0 && (
        <p style={{ color: "#b45309" }}>
          Berkas ditolak: {s.bad_files.map((f) => `${f.file} (${f.reason})`).join("; ")}
        </p>
      )}
    </div>
  );
}
