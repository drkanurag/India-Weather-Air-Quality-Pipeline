"use client";

import React, { useCallback, useEffect, useMemo, useState } from "react";
import {
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { AlertTriangle, Clock, RefreshCw, Wind } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { EmptyNotice, ErrorState, LoadingGrid } from "@/components/KpiCard";
import {
  AnimatedWeatherIcon,
  inferWeatherCondition,
} from "@/components/WeatherAnimations";
import { CITY_PALETTE, fetchApi, formatIstTimestamp, formatNumber, getAqiColor } from "@/lib/api";
import type { LiveReading } from "@/lib/types";

interface LiveWeatherResponse {
  latest: LiveReading[];
  series_24h: LiveReading[];
  polling_interval_minutes: number;
  mode: string;
}

export default function LiveWeatherPage() {
  const [data, setData] = useState<LiveWeatherResponse | null>(null);
  const [cityFilter, setCityFilter] = useState<string>("All");
  const [error, setError] = useState<string | null>(null);
  const [refreshing, setRefreshing] = useState(false);

  const fetchData = useCallback(() => {
    const q = cityFilter !== "All" ? `?city=${encodeURIComponent(cityFilter)}` : "";
    return fetchApi<LiveWeatherResponse>(`/api/v1/weather/live${q}`);
  }, [cityFilter]);

  const load = async () => {
    try {
      setRefreshing(true);
      setError(null);
      const res = await fetchData();
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to fetch live weather");
    } finally {
      setRefreshing(false);
    }
  };

  useEffect(() => {
    let cancelled = false;
    fetchData()
      .then((res) => {
        if (cancelled) return;
        setData(res);
        setError(null);
      })
      .catch((err) => {
        if (cancelled) return;
        setError(err instanceof Error ? err.message : "Failed to fetch live weather");
      });
    return () => {
      cancelled = true;
    };
  }, [fetchData]);

  const seriesPivot = useMemo(() => {
    if (!data?.series_24h) return [];
    const byTime = new Map<string, Record<string, string | number | null>>();
    data.series_24h.forEach((row) => {
      const label = new Date(row.observed_at).toLocaleTimeString("en-IN", {
        timeZone: "Asia/Kolkata",
        hour: "2-digit",
        minute: "2-digit",
        hour12: false,
      });
      if (!byTime.has(label)) {
        byTime.set(label, { time: label });
      }
      byTime.get(label)![row.city] = row.temperature_2m;
    });
    return Array.from(byTime.values());
  }, [data]);

  const citiesInChart = useMemo(() => {
    if (!data?.latest) return [];
    return data.latest.map((r) => r.city);
  }, [data]);

  return (
    <AppShell
      title="Live Weather & Synchronization Monitor"
      subtitle="15-minute Open-Meteo micro-batch polling with weather/air-quality timestamp tolerance checks"
      headerRight={
        <div className="flex items-center gap-2">
          <select
            aria-label="Filter live weather by city"
            value={cityFilter}
            onChange={(e) => setCityFilter(e.target.value)}
            className="px-3 py-2 rounded-xl text-xs font-semibold bg-[var(--bg-card)] border border-[var(--border-subtle)]"
          >
            <option value="All">All 8 Cities</option>
            {["Delhi", "Mumbai", "Bengaluru", "Chennai", "Kolkata", "Hyderabad", "Pune", "Ahmedabad"].map(
              (c) => (
                <option key={c} value={c}>
                  {c}
                </option>
              )
            )}
          </select>
          <button
            type="button"
            onClick={load}
            disabled={refreshing}
            className="inline-flex items-center gap-1.5 px-3 py-2 rounded-xl text-xs font-semibold bg-[#8B5CF6] text-white hover:bg-[#7C3AED] transition"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${refreshing ? "animate-spin" : ""}`} />
            Refresh
          </button>
        </div>
      }
    >
      <div className="glass-card p-4 flex flex-wrap items-center justify-between gap-3 text-xs">
        <div className="flex items-center gap-2">
          <Clock className="w-4 h-4 text-[#38BDF8]" />
          <span>
            Mode: <strong>15-Minute Micro-Batch Polling</strong> (Open-Meteo updates current blocks every 15 minutes; not push streaming)
          </span>
        </div>
        <span className="text-[var(--text-muted)]">Timezone locked to Asia/Kolkata (IST)</span>
      </div>

      {error ? <ErrorState message={error} onRetry={load} /> : null}
      {!data && !error ? <LoadingGrid cards={4} /> : null}
      {data && data.latest.length === 0 ? (
        <EmptyNotice message="No live weather telemetry recorded yet. Trigger weather_live_dag or wait for the 15-minute micro-batch schedule." />
      ) : null}

      {data && data.latest.length > 0 ? (
        <>
          <section className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
            {data.latest.map((item) => {
              const cond = inferWeatherCondition({
                rainMm: item.precipitation,
                windKmh: item.wind_speed_10m,
                cloudCoverPct: item.cloud_cover,
                aqi: item.us_aqi,
              });
              const isStale = item.is_stale || item.is_stale_or_mismatched;
              return (
                <div key={item.city} className="glass-card p-5 space-y-3">
                  <div className="flex items-start justify-between">
                    <div>
                      <h3 className="font-bold text-base">{item.city}</h3>
                      <p className="text-[11px] text-[var(--text-muted)]">
                        {formatIstTimestamp(item.weather_observed_at)}
                      </p>
                    </div>
                    <AnimatedWeatherIcon condition={cond} size={46} />
                  </div>

                  <div className="flex items-baseline justify-between">
                    <span className="text-3xl font-extrabold">
                      {formatNumber(item.temperature_2m, 1, "°C")}
                    </span>
                    <span className="text-xs font-bold" style={{ color: getAqiColor(item.us_aqi) }}>
                      US AQI {item.us_aqi !== null ? Math.round(item.us_aqi) : "N/A"}
                    </span>
                  </div>

                  <div className="grid grid-cols-2 gap-2 text-xs text-[var(--text-secondary)] pt-1 border-t border-[var(--border-subtle)]">
                    <span>Humidity: {formatNumber(item.relative_humidity_2m, 0, "%")}</span>
                    <span>Wind: {formatNumber(item.wind_speed_10m, 1, " km/h")}</span>
                    <span>Rain: {formatNumber(item.precipitation, 1, " mm")}</span>
                    <span>Cloud: {formatNumber(item.cloud_cover, 0, "%")}</span>
                  </div>

                  <div className="flex items-center justify-between text-[11px] pt-1">
                    <span
                      className={`inline-flex items-center gap-1 px-2 py-0.5 rounded-full font-semibold ${
                        isStale
                          ? "bg-amber-500/20 text-amber-300"
                          : "bg-emerald-500/15 text-emerald-400"
                      }`}
                    >
                      {isStale ? <AlertTriangle className="w-3 h-3" /> : null}
                      {item.freshness_label}
                    </span>
                    <span className="text-[var(--text-muted)]">Sync: {item.sync_status}</span>
                  </div>
                </div>
              );
            })}
          </section>

          <section className="glass-card p-6 space-y-4">
            <div className="flex items-center justify-between">
              <div>
                <h3 className="text-base font-bold flex items-center gap-2">
                  <Wind className="w-4 h-4 text-[#8B5CF6]" />
                  Last 24 Hours Live Temperature Trajectory (°C)
                </h3>
                <p className="text-xs text-[var(--text-secondary)]">
                  Actual rows persisted in PostgreSQL table `weather_live_readings`
                </p>
              </div>
            </div>
            <div className="h-80">
              <ResponsiveContainer width="100%" height="100%">
                <LineChart data={seriesPivot}>
                  <CartesianGrid strokeDasharray="3 3" stroke="var(--border-subtle)" />
                  <XAxis dataKey="time" tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
                  <YAxis tick={{ fontSize: 11, fill: "var(--text-muted)" }} unit="°C" />
                  <Tooltip
                    contentStyle={{
                      backgroundColor: "var(--tooltip-bg)",
                      borderColor: "var(--border-subtle)",
                      borderRadius: "12px",
                      fontSize: "12px",
                    }}
                  />
                  <Legend wrapperStyle={{ fontSize: "12px" }} />
                  {citiesInChart.map((city, idx) => (
                    <Line
                      key={city}
                      type="monotone"
                      dataKey={city}
                      stroke={CITY_PALETTE[idx % CITY_PALETTE.length]}
                      strokeWidth={2}
                      dot={false}
                      connectNulls
                    />
                  ))}
                </LineChart>
              </ResponsiveContainer>
            </div>
          </section>
        </>
      ) : null}
    </AppShell>
  );
}
