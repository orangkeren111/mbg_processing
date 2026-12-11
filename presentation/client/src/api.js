const BASE_URL = import.meta.env.VITE_API_URL || "http://localhost:3000";
//test - erck
async function fetchJson(path) {
  const res = await fetch(`${BASE_URL}${path}`);
  if (!res.ok) {
    throw new Error(`Request failed (${res.status}): ${path}`);
  }
  return res.json();
}

export const getProvinces = () => fetchJson("/api/provinces");
export const getChoropleth = () => fetchJson("/api/choropleth");
export const getScatter = () => fetchJson("/api/scatter");
export const getConvergence = (province, bin) =>
  fetchJson(`/api/convergence/${encodeURIComponent(province)}/${encodeURIComponent(bin)}`);
export const getCombined = (protein) =>
  fetchJson(`/api/combined${protein ? `?protein=${encodeURIComponent(protein)}` : ""}`);
export const getProteins = () => fetchJson("/api/proteins");
export const getQuality = () => fetchJson("/api/quality");
export const getStreamStatus = () => fetchJson("/api/stream/status");
