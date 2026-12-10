import React, { useEffect, useMemo, useState } from "react";
import { ComposableMap, Geographies, Geography } from "react-simple-maps";
import { getChoropleth } from "../api.js";

const GEO_URL = "/indonesia-provinces.geojson";

function getColor(count, maxCount) {
  if (!count) return "#f1f5f9";
  const ratio = Math.min(1, count / Math.max(1, maxCount));
  const lightness = Math.round(88 - ratio * 52);
  return `hsl(217, 78%, ${lightness}%)`;
}

export default function Choropleth() {
  const [rows, setRows] = useState([]);
  const [tooltip, setTooltip] = useState(null);
  const [error, setError] = useState("");

  useEffect(() => {
    getChoropleth().then(setRows).catch((e) => setError(e.message));
  }, []);

  const { byGeoName, maxCount } = useMemo(() => {
    const map = new Map();
    let max = 0;
    for (const r of rows) {
      map.set((r.geojson_name || r.province || "").toLowerCase(), r);
      if (r.kitchen_count > max) max = r.kitchen_count;
    }
    return { byGeoName: map, maxCount: max };
  }, [rows]);

  if (error) return <p style={{ color: "#dc2626" }}>{error}</p>;

  return (
    <div style={{ position: "relative" }}>
      <h2 style={{ marginTop: 0 }}>Kitchen Count by Province</h2>
      <ComposableMap
        projection="geoMercator"
        width={980}
        height={400}
        projectionConfig={{ center: [118, -2.5], scale: 1180 }}
        style={{ width: "100%", height: "auto" }}
      >
        <Geographies geography={GEO_URL}>
          {({ geographies }) =>
            geographies.map((geo) => {
              const name =
                geo.properties?.PROVINSI ||
                geo.properties?.Propinsi ||
                geo.properties?.NAME_1 ||
                geo.properties?.name ||
                "";
              const match = byGeoName.get(name.toLowerCase());
              const fill = getColor(match?.kitchen_count, maxCount);

              return (
                <Geography
                  key={geo.rsmKey}
                  geography={geo}
                  fill={fill}
                  stroke="#94a3b8"
                  strokeWidth={0.5}
                  onMouseEnter={() =>
                    setTooltip({
                      name,
                      count: match?.kitchen_count ?? 0,
                      avgCost: match?.avg_cost_per_portion_idr ?? "-",
                    })
                  }
                  onMouseLeave={() => setTooltip(null)}
                  style={{
                    hover: { fill: "#f59e0b", outline: "none" },
                    pressed: { outline: "none" },
                  }}
                />
              );
            })
          }
        </Geographies>
      </ComposableMap>

      {tooltip && (
        <div
          style={{
            position: "absolute",
            top: 16,
            right: 16,
            background: "#0f172a",
            color: "#ffffff",
            padding: "10px 14px",
            borderRadius: 6,
            fontSize: 13,
          }}
        >
          <div><strong>{tooltip.name}</strong></div>
          <div>Kitchens: {tooltip.count}</div>
          <div>Avg Cost (IDR): {tooltip.avgCost}</div>
        </div>
      )}
    </div>
  );
}
