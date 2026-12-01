import React, { useEffect, useMemo, useState } from "react";
import {
  CartesianGrid,
  ReferenceLine,
  ResponsiveContainer,
  Scatter,
  ScatterChart,
  Tooltip,
  XAxis,
  YAxis,
  ZAxis,
} from "recharts";
import { getScatter } from "../api.js";

const COLORS = [
  "#2563eb", "#16a34a", "#dc2626", "#d97706", "#7c3aed",
  "#0891b2", "#db2777", "#65a30d", "#ea580c", "#4f46e5",
];

export default function ScatterPCA() {
  const [points, setPoints] = useState([]);
  const [error, setError] = useState("");

  useEffect(() => {
    getScatter().then(setPoints).catch((e) => setError(e.message));
  }, []);

  const byProvince = useMemo(() => {
    const groups = new Map();
    for (const p of points) {
      if (!groups.has(p.province)) groups.set(p.province, []);
      groups.get(p.province).push(p);
    }
    return Array.from(groups.entries());
  }, [points]);

  if (error) return <p style={{ color: "#dc2626" }}>{error}</p>;

  return (
    <div>
      <h2 style={{ marginTop: 0 }}>PCA Scatter (Sampled 2,000 Kitchens)</h2>
      <div style={{ display: "flex", justifyContent: "space-between", fontSize: 12, color: "#475569", marginBottom: 8 }}>
        <span>Top-Left: small + near</span>
        <span>Top-Right: big + near</span>
      </div>
      <ResponsiveContainer width="100%" height={460}>
        <ScatterChart margin={{ top: 16, right: 24, bottom: 16, left: 16 }}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis type="number" dataKey="pc1" name="PC1" />
          <YAxis type="number" dataKey="pc2" name="PC2" />
          <ZAxis type="number" dataKey="kitchen_daily_capacity_portions" range={[30, 300]} name="Capacity" />
          <ReferenceLine x={0} stroke="#94a3b8" strokeDasharray="4 4" />
          <ReferenceLine y={0} stroke="#94a3b8" strokeDasharray="4 4" />
          <Tooltip cursor={{ strokeDasharray: "3 3" }} />
          {byProvince.map(([province, data], idx) => (
            <Scatter
              key={province}
              name={province}
              data={data}
              fill={COLORS[idx % COLORS.length]}
            />
          ))}
        </ScatterChart>
      </ResponsiveContainer>
      <div style={{ display: "flex", justifyContent: "space-between", fontSize: 12, color: "#475569", marginTop: 8 }}>
        <span>Bottom-Left: small + far</span>
        <span>Bottom-Right: big + far</span>
      </div>
    </div>
  );
}
