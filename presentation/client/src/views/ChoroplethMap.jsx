import React, { useMemo, useState } from "react";
import { ComposableMap, Geographies, Geography } from "react-simple-maps";

const GEO_URL = "/indonesia-provinces.geojson";

function getColor(count, maxCount) {
  if (!count) return "#f1f5f9";
  const ratio = Math.min(1, count / Math.max(1, maxCount));
  const lightness = Math.round(88 - ratio * 52);
  return `hsl(217, 78%, ${lightness}%)`;
}

// items: [{ geojson_name, count, avgCost, extra? }]
export default function ChoroplethMap({ items, countLabel = "Kitchens" }) {
  const [tooltip, setTooltip] = useState(null);

  const { byName, maxCount } = useMemo(() => {
    const map = new Map();
    let max = 0;
    for (const it of items) {
      map.set((it.geojson_name || "").toLowerCase(), it);
      if (it.count > max) max = it.count;
    }
    return { byName: map, maxCount: max };
  }, [items]);

  return (
    <div style={{ position: "relative" }}>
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
              const match = byName.get(name.toLowerCase());
              return (
                <Geography
                  key={geo.rsmKey}
                  geography={geo}
                  fill={getColor(match?.count, maxCount)}
                  stroke="#94a3b8"
                  strokeWidth={0.5}
                  onMouseEnter={() =>
                    setTooltip({ name, count: match?.count ?? 0, avgCost: match?.avgCost ?? "-", extra: match?.extra })
                  }
                  onMouseLeave={() => setTooltip(null)}
                  style={{ hover: { fill: "#f59e0b", outline: "none" }, pressed: { outline: "none" } }}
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
          <div>{countLabel}: {tooltip.count}</div>
          <div>Avg Cost (IDR): {tooltip.avgCost}</div>
          {tooltip.extra && <div>{tooltip.extra}</div>}
        </div>
      )}
    </div>
  );
}
