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
import { AlertCircle, ShieldAlert } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { EmptyNotice, ErrorState, LoadingGrid } from "@/components/KpiCard";
import { RiskMeter } from "@/components/WeatherAnimations";
import { CITY_PALETTE, fetchApi } from "@/lib/api";
import type { RiskScoreRecord } from "@/lib/types";

interface WeeklyHeatCell {
  city: string;
  iso_week: string;
  week_start: string;
  avg_max_us_aqi: number | null;
  avg_pm25: number | null;
}

interface RiskResponse {
  latest_scores: RiskScoreRecord[];
  history: {
    observation_date?: string;
    score_date?: string;
    city: string;
    risk_score: number | null;
    risk_category: string;
    score_confidence: string;
  }[];
  weekly_heatmap: WeeklyHeatCell[];
  rubric: {
    max_score: number;
    disclaimer: string;
  };
}

function heatCellBg(aqi: number | null): string {
  if (aqi === null) return "rgba(100,116,139,0.2)";
  if (aqi <= 50) return "rgba(34,197,94,0.35)";
  if (aqi <= 100) return "rgba(245,158,11,0.45)";
  if (aqi <= 150) return "rgba(249,115,22,0.58)";
  return "rgba(239,68,68,0.72)";
}

export default function RiskAnalysisPage() {
  const [data, setData] = useState<RiskResponse | null>(null);
  const [categoryFilter, setCategoryFilter] = useState("All");
  const [error, setError] = useState<string | null>(null);

  const fetchData = useCallback(() => {
    const q = categoryFilter !== "All" ? `?risk_category=${encodeURIComponent(categoryFilter)}` : "";
    return fetchApi<RiskResponse>(`/api/v1/risk${q}`);
  }, [categoryFilter]);

  const load = async () => {
    try {
      setError(null);
      const res = await fetchData();
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load risk analysis");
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
        setError(err instanceof Error ? err.message : "Failed to load risk analysis");
      });
    return () => {
      cancelled = true;
    };
  }, [fetchData]);

  const historySeries = useMemo(() => {
    if (!data?.history) return [];
    const byDate = new Map<string, Record<string, string | number | null>>();
    data.history.forEach((r) => {
      const dt = r.observation_date || r.score_date || "";
      if (!dt) return;
      if (!byDate.has(dt)) byDate.set(dt, { score_date: dt });
      byDate.get(dt)![r.city] = r.risk_score;
    });
    return Array.from(byDate.values());
  }, [data]);

  const heatmapMatrix = useMemo(() => {
    if (!data?.weekly_heatmap) return { weeks: [], cities: [] as string[], lookup: new Map<string, WeeklyHeatCell>() };
    const weeks = Array.from(new Set(data.weekly_heatmap.map((h) => h.iso_week))).slice(-8);
    const cities = Array.from(new Set(data.weekly_heatmap.map((h) => h.city)));
    const lookup = new Map<string, WeeklyHeatCell>();
    data.weekly_heatmap.forEach((h) => lookup.set(`${h.city}::${h.iso_week}`, h));
    return { weeks, cities, lookup };
  }, [data]);

  return (
    <AppShell
      title="Environmental Risk Analysis"
      subtitle="Transparent 0–9 rule-based multi-factor scoring with data confidence gating"
      headerRight={
        <select
          aria-label="Filter by environmental risk category"
          value={categoryFilter}
          onChange={(e) => setCategoryFilter(e.target.value)}
          className="px-3 py-2 rounded-xl text-xs font-semibold bg-[var(--bg-card)] border border-[var(--border-subtle)]"
        >
          <option value="All">All Risk Categories</option>
          <option value="Low">Low (0–2)</option>
          <option value="Moderate">Moderate (3–4)</option>
          <option value="High">High (5–6)</option>
          <option value="Severe">Severe (7–9)</option>
          <option value="Insufficient Data">Insufficient Data</option>
        </select>
      }
    >
      <div className="glass-card p-4 border-amber-500/30 bg-amber-500/5 flex items-start gap-3 text-xs">
        <AlertCircle className="w-4 h-4 text-amber-400 shrink-0 mt-0.5" />
        <span>
          {data?.rubric.disclaimer ||
            "Educational environmental risk indicator (0–9 scale) built from Open-Meteo model variables and US AQI; not medical or official CPCB National AQI health advice."}
        </span>
      </div>

      {error ? <ErrorState message={error} onRetry={load} /> : null}
      {!data && !error ? <LoadingGrid cards={4} /> : null}
      {data && data.latest_scores.length === 0 ? (
        <EmptyNotice message="No city risk scores computed yet. Execute weather_master_pipeline_dag in Airflow to generate risk scores and historical scores." />
      ) : null}

      {data && data.latest_scores.length > 0 ? (
        <>
          <section className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-4">
            {data.latest_scores.map((item) => (
              <div key={item.city} className="glass-card p-5 space-y-3">
                <div className="flex items-center justify-between">
                  <h3 className="font-bold text-base">{item.city}</h3>
                  <span className="text-[11px] text-[var(--text-muted)]">{item.score_date}</span>
                </div>
                <RiskMeter
                  score={item.risk_score}
                  category={item.risk_category}
                  confidence={item.score_confidence}
                />
                <p className="text-[11px] text-[var(--text-secondary)] leading-relaxed pt-1 border-t border-[var(--border-subtle)]">
                  {item.contributing_factors}
                </p>
              </div>
            ))}
          </section>

          <section className="grid grid-cols-1 lg:grid-cols-2 gap-6">
            <div className="glass-card p-6 space-y-4">
              <h3 className="text-base font-bold flex items-center gap-2">
                <ShieldAlert className="w-4 h-4 text-[#8B5CF6]" />
                Risk Score Component Breakdown (Stacked 0–9)
              </h3>
              <div className="h-72">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={data.latest_scores}>
                    <CartesianGrid strokeDasharray="3 3" stroke="var(--border-subtle)" />
                    <XAxis dataKey="city" tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
                    <YAxis domain={[0, 9]} tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
                    <Tooltip
                      contentStyle={{
                        backgroundColor: "var(--tooltip-bg)",
                        borderColor: "var(--border-subtle)",
                        borderRadius: "12px",
                        fontSize: "12px",
                      }}
                    />
                    <Legend wrapperStyle={{ fontSize: "11px" }} />
                    <Bar dataKey="aqi_points" stackId="a" name="AQI (0–4)" fill="#8B5CF6" />
                    <Bar dataKey="heat_points" stackId="a" name="Heat (0–2)" fill="#F97316" />
                    <Bar dataKey="pm25_trend_points" stackId="a" name="PM2.5 Rising (0–1)" fill="#EF4444" />
                    <Bar dataKey="rain_points" stackId="a" name="Rain (0–1)" fill="#38BDF8" />
                    <Bar dataKey="humidity_points" stackId="a" name="Humidity (0–1)" fill="#22C55E" />
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </div>

            <div className="glass-card p-6 space-y-4">
              <h3 className="text-base font-bold">30-Day Historical Risk Score Trajectory</h3>
              <div className="h-72">
                <ResponsiveContainer width="100%" height="100%">
                  <LineChart data={historySeries}>
                    <CartesianGrid strokeDasharray="3 3" stroke="var(--border-subtle)" />
                    <XAxis dataKey="score_date" tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
                    <YAxis domain={[0, 9]} tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
                    <Tooltip
                      contentStyle={{
                        backgroundColor: "var(--tooltip-bg)",
                        borderColor: "var(--border-subtle)",
                        borderRadius: "12px",
                        fontSize: "12px",
                      }}
                    />
                    <Legend wrapperStyle={{ fontSize: "11px" }} />
                    {data.latest_scores.map((c, idx) => (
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
          </section>

          {/* City-wise Weekly Pollution Intensity Matrix Heatmap */}
          <section className="glass-card p-6 space-y-4 overflow-x-auto">
            <div>
              <h3 className="text-base font-bold">City-Wise Weekly US AQI Intensity Matrix</h3>
              <p className="text-xs text-[var(--text-secondary)]">
                ISO week grid computed across PostgreSQL daily history (`weather_features_final`)
              </p>
            </div>
            <table className="w-full text-xs text-center border-separate border-spacing-1.5">
              <thead>
                <tr className="text-[var(--text-muted)]">
                  <th className="text-left py-1 pr-3">City</th>
                  {heatmapMatrix.weeks.map((wk) => (
                    <th key={wk} className="py-1 px-2 font-mono">
                      {wk}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {heatmapMatrix.cities.map((city) => (
                  <tr key={city}>
                    <td className="text-left font-bold pr-3">{city}</td>
                    {heatmapMatrix.weeks.map((wk) => {
                      const cell = heatmapMatrix.lookup.get(`${city}::${wk}`);
                      const aqi = cell?.avg_max_us_aqi ?? null;
                      return (
                        <td
                          key={wk}
                          className="rounded-lg py-2 px-2 font-semibold"
                          style={{ backgroundColor: heatCellBg(aqi) }}
                          title={`${city} · ${wk}: US AQI ${aqi ?? "N/A"}`}
                        >
                          {aqi !== null ? Math.round(aqi) : "—"}
                        </td>
                      );
                    })}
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
