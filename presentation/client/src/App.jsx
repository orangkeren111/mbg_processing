import React, { useState } from "react";
import Choropleth from "./views/Choropleth.jsx";
import ScatterPCA from "./views/ScatterPCA.jsx";
import Convergence from "./views/Convergence.jsx";
import Combined from "./views/Combined.jsx";
import Quality from "./views/Quality.jsx";
import LiveStreaming from "./views/LiveStreaming.jsx";

const TABS = [
  { id: "choropleth", label: "Province Choropleth" },
  { id: "scatter", label: "PCA Scatter" },
  { id: "combined", label: "Combined (Batch + Stream)" },
  { id: "quality", label: "Data Quality" },
  { id: "live", label: "Live Streaming" },
  { id: "convergence", label: "Batch vs Stream Convergence" },
];

export default function App() {
  const [activeTab, setActiveTab] = useState("choropleth");

  return (
    <div style={{ fontFamily: "system-ui, sans-serif", maxWidth: 1200, margin: "0 auto", padding: 24 }}>
      <header style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 20 }}>
        <h1 style={{ margin: 0, fontSize: 22 }}>MBG Processing Dashboard</h1>
        <nav style={{ display: "flex", gap: 8 }}>
          {TABS.map((tab) => (
            <button
              key={tab.id}
              onClick={() => setActiveTab(tab.id)}
              style={{
                padding: "8px 14px",
                borderRadius: 6,
                border: "1px solid #cbd5e1",
                background: activeTab === tab.id ? "#0f172a" : "#ffffff",
                color: activeTab === tab.id ? "#ffffff" : "#0f172a",
                cursor: "pointer",
                fontWeight: 500,
              }}
            >
              {tab.label}
            </button>
          ))}
        </nav>
      </header>

      <main style={{ border: "1px solid #e2e8f0", borderRadius: 8, padding: 20, background: "#ffffff" }}>
        {activeTab === "choropleth" && <Choropleth />}
        {activeTab === "scatter" && <ScatterPCA />}
        {activeTab === "combined" && <Combined />}
        {activeTab === "quality" && <Quality />}
        {activeTab === "live" && <LiveStreaming />}
        {activeTab === "convergence" && <Convergence />}
      </main>
    </div>
  );
}
