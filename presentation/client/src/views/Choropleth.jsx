import React, { useEffect, useMemo, useState } from "react";
import { getChoropleth } from "../api.js";
import ChoroplethMap from "./ChoroplethMap.jsx";

export default function Choropleth() {
  const [rows, setRows] = useState([]);
  const [error, setError] = useState("");

  useEffect(() => {
    getChoropleth().then(setRows).catch((e) => setError(e.message));
  }, []);

  const items = useMemo(
    () =>
      rows.map((r) => ({
        geojson_name: r.geojson_name || r.province,
        count: r.kitchen_count,
        avgCost: r.avg_cost_per_portion_idr,
      })),
    [rows]
  );

  if (error) return <p style={{ color: "#dc2626" }}>{error}</p>;

  return (
    <div>
      <h2 style={{ marginTop: 0 }}>Kitchen Count by Province</h2>
      <ChoroplethMap items={items} />
    </div>
  );
}
