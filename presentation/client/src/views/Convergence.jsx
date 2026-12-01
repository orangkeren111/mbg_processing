import React, { useEffect, useState } from "react";
import {
  CartesianGrid,
  Line,
  LineChart,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { getConvergence, getProvinces } from "../api.js";

const BINS = ["short", "medium", "long"];

export default function Convergence() {
  const [provinces, setProvinces] = useState([]);
  const [province, setProvince] = useState("");
  const [bin, setBin] = useState("short");
  const [data, setData] = useState({ batch: null, stream_history: [] });
  const [error, setError] = useState("");

  useEffect(() => {
    getProvinces()
      .then((list) => {
        setProvinces(list);
        if (list.length > 0) setProvince(list[0]);
      })
      .catch((e) => setError(e.message));
  }, []);

  useEffect(() => {
    if (!province) return;
    getConvergence(province, bin).then(setData).catch((e) => setError(e.message));
  }, [province, bin]);

  if (error) return <p style={{ color: "#dc2626" }}>{error}</p>;

  return (
    <div>
      <div style={{ display: "flex", gap: 12, alignItems: "center", marginBottom: 16 }}>
        <h2 style={{ margin: 0, marginRight: "auto" }}>Batch vs Stream Convergence</h2>
        <select value={province} onChange={(e) => setProvince(e.target.value)} style={{ padding: "6px 10px" }}>
          {provinces.map((p) => (
            <option key={p} value={p}>{p}</option>
          ))}
        </select>
        <select value={bin} onChange={(e) => setBin(e.target.value)} style={{ padding: "6px 10px" }}>
          {BINS.map((b) => (
            <option key={b} value={b}>{b}</option>
          ))}
        </select>
      </div>

      <ResponsiveContainer width="100%" height={420}>
        <LineChart data={data.stream_history} margin={{ top: 16, right: 24, bottom: 16, left: 16 }}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="batch_id" type="number" domain={[1, 10]} tickCount={10} />
          <YAxis />
          <Tooltip />
          <Line type="monotone" dataKey="avg_cost" stroke="#2563eb" strokeWidth={2} dot />
          {data.batch?.avg_cost_per_portion_idr != null && (
            <ReferenceLine
              y={data.batch.avg_cost_per_portion_idr}
              stroke="#dc2626"
              strokeDasharray="5 5"
              label={`Batch Avg: ${data.batch.avg_cost_per_portion_idr}`}
            />
          )}
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}
