export async function fetchApi<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    cache: "no-store",
    ...init,
    headers: {
      Accept: "application/json",
      ...(init?.headers || {}),
    },
  });
  if (!res.ok) {
    let message = `API request failed (${res.status})`;
    try {
      const body = await res.json();
      if (body?.detail) {
        message = String(body.detail);
      }
    } catch {
      // Ignore JSON decode errors for non-JSON error payloads
    }
    throw new Error(message);
  }
  return res.json() as Promise<T>;
}

export function formatNumber(val: number | null | undefined, digits = 1, suffix = ""): string {
  if (val === null || val === undefined || Number.isNaN(val)) {
    return "Unavailable";
  }
  return `${Number(val).toFixed(digits)}${suffix}`;
}

export function formatIstTimestamp(iso: string | null | undefined): string {
  if (!iso) return "Unavailable";
  try {
    const dt = new Date(iso);
    return dt.toLocaleString("en-IN", {
      timeZone: "Asia/Kolkata",
      day: "2-digit",
      month: "short",
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
    }) + " IST";
  } catch {
    return iso;
  }
}

export function getRiskColor(category: string | null | undefined): string {
  switch (category) {
    case "Low":
      return "#22C55E";
    case "Moderate":
      return "#F59E0B";
    case "High":
      return "#F97316";
    case "Severe":
      return "#EF4444";
    default:
      return "#64748B";
  }
}

export function getAqiColor(aqi: number | null | undefined): string {
  if (aqi === null || aqi === undefined) return "#64748B";
  if (aqi <= 50) return "#22C55E";
  if (aqi <= 100) return "#F59E0B";
  if (aqi <= 150) return "#F97316";
  if (aqi <= 200) return "#EF4444";
  if (aqi <= 300) return "#A855F7";
  return "#991B1B";
}

export function getAqiLabel(aqi: number | null | undefined): string {
  if (aqi === null || aqi === undefined) return "Unavailable";
  if (aqi <= 50) return "Good";
  if (aqi <= 100) return "Moderate";
  if (aqi <= 150) return "Sensitive";
  if (aqi <= 200) return "Unhealthy";
  if (aqi <= 300) return "Very Unhealthy";
  return "Hazardous";
}

export const CITY_PALETTE = [
  "#8B5CF6",
  "#38BDF8",
  "#22C55E",
  "#F59E0B",
  "#F43F5E",
  "#14B8A6",
  "#EC4899",
  "#A3E635",
];
