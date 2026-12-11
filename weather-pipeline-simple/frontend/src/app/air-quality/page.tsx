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
  Scatter,
  ScatterChart,
  Tooltip,
  XAxis,
  YAxis,
  ZAxis,
} from "recharts";
import { Info, Wind } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { EmptyNotice, ErrorState, LoadingGrid } from "@/components/KpiCard";
import { AqiGauge } from "@/components/WeatherAnimations";
import { CITY_PALETTE, fetchApi, formatNumber, getAqiColor } from "@/lib/api";
import type { CitySnapshot } from "@/lib/types";

interface AirQualityResponse {
  latest: CitySnapshot[];
  trend: CitySnapshot[];
  days: number;
  aqi_standard_note: {
    used_standard: string;
    india_naqi_difference: string;
  };
}

export default function AirQualityPage() {
  const [data, setData] = useState<AirQualityResponse | null>(null);
  const [selectedCity, setSelectedCity] = useState("All");
  const [days, setDays] = useState(30);
  const [error, setError] = useState<string | null>(null);

  const fetchData = useCallback(() => {
    const qCity = selectedCity !== "All" ? `&city=${encodeURIComponent(selectedCity)}` : "";
    return fetchApi<AirQualityResponse>(`/api/v1/air-quality?days=${days}${qCity}`);
  }, [selectedCity, days]);

  const load = async () => {
    try {
      setError(null);
      const res = await fetchData();
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load air quality data");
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
        setError(err instanceof Error ? err.message : "Failed to load air quality data");
      });
    return () => {
      cancelled = true;
    };
  }, [fetchData]);

  const trendSeries = useMemo(() => {
    if (!data?.trend) return [];
    const byDate = new Map<string, Record<string, string | number | null>>();
    data.trend.forEach((row) => {
      if (!byDate.has(row.date)) byDate.set(row.date, { date: row.date });
      byDate.get(row.date)![row.city] = row.aqi_max;
    });
    return Array.from(byDate.values());
  }, [data]);

  const scatterData = useMemo(() => {
    if (!data?.latest) return [];
    return data.latest
      .filter((r) => r.temp_mean !== null && r.aqi_max !== null)
      .map((r) => ({
        city: r.city,
        temp_mean: r.temp_mean,
        aqi_max: r.aqi_max,
        pm25_mean: r.pm25_mean ?? 10,
      }));
  }, [data]);

  const spotlight = data?.latest[0];

  return (
    <AppShell
      title="Air Quality & Pollutant Intelligence"
      subtitle="PM2.5, PM10, NO2, SO2, CO, Ozone, Dust & US AQI monitoring across Indian urban centers"
      headerRight={
        <div className="flex items-center gap-2">
          <select
            aria-label="Filter air quality by city"
            value={selectedCity}
            onChange={(e) => setSelectedCity(e.target.value)}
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
          <select
            aria-label="Select history window"
            value={days}
            onChange={(e) => setDays(Number(e.target.value))}
            className="px-3 py-2 rounded-xl text-xs font-semibold bg-[var(--bg-card)] border border-[var(--border-subtle)]"
          >
            <option value={14}>14 Days</option>
            <option value={30}>30 Days</option>
            <option value={60}>60 Days</option>
            <option value={90}>90 Days</option>
          </select>
        </div>
      }
    >
      {error ? <ErrorState message={error} onRetry={load} /> : null}
      {!data && !error ? <LoadingGrid cards={4} /> : null}
      {data && data.latest.length === 0 ? (
        <EmptyNotice message="No daily air-quality summaries available yet. Execute weather_master_pipeline_dag in Airflow to compute US AQI & pollutant tables." />
      ) : null}

      {data && data.latest.length > 0 ? (
        <>
          <div className="glass-card p-4 border-sky-500/30 bg-sky-500/5 flex items-start gap-3 text-xs">
            <Info className="w-4 h-4 text-[#38BDF8] shrink-0 mt-0.5" />
            <div>
              <strong>{data.aqi_standard_note.used_standard}:</strong>{" "}
              <span className="text-[var(--text-secondary)]">
                {data.aqi_standard_note.india_naqi_difference}
              </span>
            </div>
          </div>

          {spotlight ? (
            <section className="grid grid-cols-1 lg:grid-cols-12 gap-6">
              <div className="lg:col-span-4 glass-card p-6 flex flex-col items-center justify-center">
                <AqiGauge aqi={spotlight.aqi_max} city={spotlight.city} sublabel="Latest Daily Max US AQI" />
              </div>

              <div className="lg:col-span-8 glass-card p-6 space-y-4">
                <h3 className="text-base font-bold flex items-center gap-2">
                  <Wind className="w-4 h-4 text-[#8B5CF6]" />
                  PM2.5 vs PM10 Concentration Comparison (µg/m³)
                </h3>
                <div className="h-64">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={data.latest}>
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
                      <Bar dataKey="pm25_mean" name="PM2.5 Mean" fill="#8B5CF6" radius={[6, 6, 0, 0]} />
                      <Bar dataKey="pm10_mean" name="PM10 Mean" fill="#38BDF8" radius={[6, 6, 0, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
              </div>
            </section>
          ) : null}

          <section className="grid grid-cols-1 lg:grid-cols-12 gap-6">
            <div className="lg:col-span-7 glass-card p-6 space-y-4">
              <h3 className="text-base font-bold">Historical Daily Max US AQI Trend</h3>
              <div className="h-72">
                <ResponsiveContainer width="100%" height="100%">
                  <LineChart data={trendSeries}>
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
                    {data.latest.map((c, idx) => (
                      <Line
                        key={c.city}
                        type="monotone"
                        dataKey={c.city}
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

            <div className="lg:col-span-5 glass-card p-6 space-y-4">
              <h3 className="text-base font-bold">Temperature (°C) vs US AQI Relationship</h3>
              <div className="h-72">
                <ResponsiveContainer width="100%" height="100%">
                  <ScatterChart>
                    <CartesianGrid strokeDasharray="3 3" stroke="var(--border-subtle)" />
                    <XAxis
                      type="number"
                      dataKey="temp_mean"
                      name="Mean Temp"
                      unit="°C"
                      tick={{ fontSize: 11, fill: "var(--text-muted)" }}
                    />
                    <YAxis
                      type="number"
                      dataKey="aqi_max"
                      name="US AQI Max"
                      tick={{ fontSize: 11, fill: "var(--text-muted)" }}
                    />
                    <ZAxis type="number" dataKey="pm25_mean" range={[80, 320]} name="PM2.5" />
                    <Tooltip
                      cursor={{ strokeDasharray: "3 3" }}
                      contentStyle={{
                        backgroundColor: "var(--tooltip-bg)",
                        borderColor: "var(--border-subtle)",
                        borderRadius: "12px",
                        fontSize: "12px",
                      }}
                    />
                    <Scatter name="Cities" data={scatterData} fill="#F59E0B" />
                  </ScatterChart>
                </ResponsiveContainer>
              </div>
            </div>
          </section>

          <section className="glass-card p-6 overflow-x-auto">
            <h3 className="text-base font-bold mb-4">Multi-Pollutant Station Table</h3>
            <table className="w-full text-xs text-left">
              <thead className="text-[var(--text-muted)] border-b border-[var(--border-subtle)]">
                <tr>
                  <th className="py-2.5 pr-4">City</th>
                  <th className="py-2.5 pr-4">US AQI Max</th>
                  <th className="py-2.5 pr-4">Category</th>
                  <th className="py-2.5 pr-4">PM2.5</th>
                  <th className="py-2.5 pr-4">PM10</th>
                  <th className="py-2.5 pr-4">NO₂</th>
                  <th className="py-2.5 pr-4">SO₂</th>
                  <th className="py-2.5 pr-4">CO</th>
                  <th className="py-2.5 pr-4">O₃ Max</th>
                  <th className="py-2.5">Dust Max</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[var(--border-subtle)]">
                {data.latest.map((row) => (
                  <tr key={row.city} className="hover:bg-white/5">
                    <td className="py-2.5 pr-4 font-bold">{row.city}</td>
                    <td className="py-2.5 pr-4 font-bold" style={{ color: getAqiColor(row.aqi_max) }}>
                      {row.aqi_max !== null ? Math.round(row.aqi_max) : "Unavailable"}
                    </td>
                    <td className="py-2.5 pr-4">{row.aqi_category ?? "Unavailable"}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.pm25_mean, 1)}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.pm10_mean, 1)}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.no2_mean, 1)}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.so2_mean, 1)}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.co_mean, 1)}</td>
                    <td className="py-2.5 pr-4">{formatNumber(row.ozone_max, 1)}</td>
                    <td className="py-2.5">{formatNumber(row.dust_max, 1)}</td>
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
