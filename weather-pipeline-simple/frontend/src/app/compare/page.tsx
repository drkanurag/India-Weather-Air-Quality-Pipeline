"use client";

import React, { useCallback, useEffect, useMemo, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { Scale } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { EmptyNotice, ErrorState, LoadingGrid } from "@/components/KpiCard";
import { CITY_PALETTE, fetchApi, formatNumber, getRiskColor } from "@/lib/api";
import type { CitySnapshot } from "@/lib/types";

interface CompareResponse {
  selected_cities: string[];
  available_cities: string[];
  days: number;
  snapshots: CitySnapshot[];
  series: CitySnapshot[];
}

export default function ComparePage() {
  const [selected, setSelected] = useState<string[]>(["Delhi", "Mumbai", "Bengaluru", "Kolkata"]);
  const [days, setDays] = useState(30);
  const [data, setData] = useState<CompareResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  const fetchData = useCallback(() => {
    const q = encodeURIComponent(selected.join(","));
    return fetchApi<CompareResponse>(`/api/v1/compare?cities=${q}&days=${days}`);
  }, [selected, days]);

  const load = async () => {
    if (selected.length === 0) return;
    try {
      setError(null);
      const res = await fetchData();
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to compare cities");
    }
  };

  useEffect(() => {
    if (selected.length === 0) return;
    let cancelled = false;
    fetchData()
      .then((res) => {
        if (cancelled) return;
        setData(res);
        setError(null);
      })
      .catch((err) => {
        if (cancelled) return;
        setError(err instanceof Error ? err.message : "Failed to compare cities");
      });
    return () => {
      cancelled = true;
    };
  }, [selected.length, fetchData]);

  const toggleCity = (city: string) => {
    setSelected((prev) => {
      if (prev.includes(city)) {
        return prev.length > 1 ? prev.filter((c) => c !== city) : prev;
      }
      if (prev.length >= 6) return prev;
      return [...prev, city];
    });
  };

  const pm25Series = useMemo(() => {
    if (!data?.series) return [];
    const byDate = new Map<string, Record<string, string | number | null>>();
    data.series.forEach((r) => {
      if (!byDate.has(r.date)) byDate.set(r.date, { date: r.date });
      byDate.get(r.date)![r.city] = r.pm25_mean;
    });
    return Array.from(byDate.values());
  }, [data]);

  return (
    <AppShell
      title="Side-by-Side City Comparison"
      subtitle="Compare weather extremes, rainfall, particulate matter, and risk tiers across Indian cities"
      headerRight={
        <select
          aria-label="Comparison days window"
          value={days}
          onChange={(e) => setDays(Number(e.target.value))}
          className="px-3 py-2 rounded-xl text-xs font-semibold bg-[var(--bg-card)] border border-[var(--border-subtle)]"
        >
          <option value={14}>14 Days</option>
          <option value={30}>30 Days</option>
          <option value={60}>60 Days</option>
          <option value={90}>90 Days</option>
        </select>
      }
    >
      <section className="glass-card p-5 space-y-3">
        <div className="flex items-center justify-between text-xs">
          <span className="font-semibold flex items-center gap-2">
            <Scale className="w-4 h-4 text-[#8B5CF6]" />
            Select Cities to Compare (1 to 6)
          </span>
          <span className="text-[var(--text-muted)]">{selected.length} selected</span>
        </div>
        <div className="flex flex-wrap gap-2">
          {(
            data?.available_cities || [
              "Delhi",
              "Mumbai",
              "Bengaluru",
              "Chennai",
              "Kolkata",
              "Hyderabad",
              "Pune",
              "Ahmedabad",
            ]
          ).map((city) => {
            const active = selected.includes(city);
            return (
              <button
                key={city}
                type="button"
                onClick={() => toggleCity(city)}
                className={`px-3.5 py-1.5 rounded-full text-xs font-semibold border transition ${
                  active
                    ? "bg-[#8B5CF6] border-[#8B5CF6] text-white"
                    : "border-[var(--border-subtle)] bg-[var(--bg-card)] text-[var(--text-secondary)] hover:border-slate-500"
                }`}
              >
                {city}
              </button>
            );
          })}
        </div>
      </section>

      {error ? <ErrorState message={error} onRetry={load} /> : null}
      {!data && !error ? <LoadingGrid cards={4} /> : null}
      {data && data.snapshots.length === 0 ? (
        <EmptyNotice message="No city comparison snapshots exist yet. Trigger weather_master_pipeline_dag in Airflow first." />
      ) : null}

      {data && data.snapshots.length > 0 ? (
        <>
          <section className="grid grid-cols-1 lg:grid-cols-2 gap-6">
            <div className="glass-card p-6 space-y-4">
              <h3 className="text-base font-bold">PM2.5 Multi-City Trend (µg/m³)</h3>
              <div className="h-72">
                <ResponsiveContainer width="100%" height="100%">
                  <LineChart data={pm25Series}>
                    <CartesianGrid strokeDasharray="3 3" stroke="var(--border-subtle)" />
                    <XAxis dataKey="date" tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
                    <YAxis tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
                    <Tooltip
                      contentStyle={{
                        backgroundColor: "var(--tooltip-bg)",
                        borderColor: "var(--border-subtle)",
                        borderRadius: "12px",
                        fontSize: "12px",
                      }}
                    />
                    <Legend wrapperStyle={{ fontSize: "12px" }} />
                    {data.selected_cities.map((city, idx) => (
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
            </div>

            <div className="glass-card p-6 space-y-4">
              <h3 className="text-base font-bold">City-Wise Rainfall & Wind Max Comparison</h3>
              <div className="h-72">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={data.snapshots}>
                    <CartesianGrid strokeDasharray="3 3" stroke="var(--border-subtle)" />
                    <XAxis dataKey="city" tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
                    <YAxis tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
                    <Tooltip
                      contentStyle={{
                        backgroundColor: "var(--tooltip-bg)",
                        borderColor: "var(--border-subtle)",
                        borderRadius: "12px",
                        fontSize: "12px",
                      }}
                    />
                    <Legend wrapperStyle={{ fontSize: "12px" }} />
                    <Bar dataKey="rain_sum_mm" name="Rainfall (mm)" fill="#38BDF8" radius={[6, 6, 0, 0]} />
                    <Bar dataKey="wind_max_kmh" name="Max Wind (km/h)" fill="#8B5CF6" radius={[6, 6, 0, 0]} />
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </div>
          </section>

          <section className="glass-card p-6 overflow-x-auto">
            <h3 className="text-base font-bold mb-4">Comparative Snapshot Matrix</h3>
            <table className="w-full text-xs text-left">
              <thead className="text-[var(--text-muted)] border-b border-[var(--border-subtle)]">
                <tr>
                  <th className="py-2.5 pr-4">City</th>
                  <th className="py-2.5 pr-4">Temp Mean</th>
                  <th className="py-2.5 pr-4">Feels Like Max</th>
                  <th className="py-2.5 pr-4">Humidity</th>
                  <th className="py-2.5 pr-4">Rain Sum</th>
                  <th className="py-2.5 pr-4">PM2.5</th>
                  <th className="py-2.5 pr-4">US AQI Max</th>
                  <th className="py-2.5 pr-4">Risk Score</th>
                  <th className="py-2.5">Completeness</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[var(--border-subtle)]">
                {data.snapshots.map((row) => (
                  <tr key={row.city} className="hover:bg-white/5">
                    <td className="py-2.5 pr-4 font-bold">{row.city}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.temp_mean, 1, "°C")}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.apparent_temp_max, 1, "°C")}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.humidity_mean, 0, "%")}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.rain_sum_mm, 1, " mm")}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.pm25_mean, 1)}</td>
                    <td className="py-2.5 pr-4">{row.aqi_max ?? "N/A"}</td>
                    <td className="py-2.5 pr-4 font-bold" style={{ color: getRiskColor(row.risk_category) }}>
                      {row.risk_score ?? "—"} / 9 ({row.risk_category})
                    </td>
                    <td className="py-2.5">{formatNumber(row.data_completeness_pct, 1, "%")}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </section>
        </>
      ) : null}
    </AppShell>
  );
}
