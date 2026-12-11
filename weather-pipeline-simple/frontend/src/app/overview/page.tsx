"use client";

import React, { useCallback, useEffect, useMemo, useState } from "react";
import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { Activity, CloudRain, ShieldAlert, Thermometer, Wind } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { EmptyNotice, ErrorState, KpiCard, LoadingGrid } from "@/components/KpiCard";
import {
  AnimatedCounter,
  AnimatedWeatherIcon,
  inferWeatherCondition,
  RadialMetricRing,
} from "@/components/WeatherAnimations";
import { fetchApi, formatIstTimestamp, formatNumber, getRiskColor } from "@/lib/api";
import type { CitySnapshot, KpiMetric, LiveReading } from "@/lib/types";

interface OverviewResponse {
  summary: {
    total_cities: number;
    avg_max_daily_aqi: number | null;
    highest_risk_score: number | null;
    avg_temp_c: number | null;
    latest_batch_date: string | null;
  };
  kpis: KpiMetric[];
  cities: CitySnapshot[];
  top_risk_cities: CitySnapshot[];
  risk_distribution: { risk_category: string; city_count: number }[];
}

interface CityDetailResponse {
  history_30d: CitySnapshot[];
  live_recent: LiveReading[];
}

export default function OverviewPage() {
  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [selectedCity, setSelectedCity] = useState("Delhi");
  const [cityDetail, setCityDetail] = useState<CityDetailResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  const fetchOverview = useCallback(() => {
    return fetchApi<OverviewResponse>("/api/v1/overview");
  }, []);

  const loadOverview = async () => {
    try {
      setError(null);
      const res = await fetchOverview();
      setOverview(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load environmental overview");
    }
  };

  useEffect(() => {
    let cancelled = false;
    fetchOverview()
      .then((res) => {
        if (cancelled) return;
        setOverview(res);
        setError(null);
      })
      .catch((err) => {
        if (cancelled) return;
        setError(err instanceof Error ? err.message : "Failed to load environmental overview");
      });
    return () => {
      cancelled = true;
    };
  }, [fetchOverview]);

  useEffect(() => {
    if (!selectedCity) return;
    fetchApi<CityDetailResponse>(`/api/v1/cities/${encodeURIComponent(selectedCity)}`)
      .then(setCityDetail)
      .catch(() => setCityDetail(null));
  }, [selectedCity]);

  const active = useMemo(
    () => overview?.cities.find((c) => c.city === selectedCity) || overview?.cities[0] || null,
    [overview, selectedCity]
  );

  const chartSeries = useMemo(() => {
    if (!cityDetail?.history_30d) return [];
    return [...cityDetail.history_30d]
      .sort((a, b) => a.date.localeCompare(b.date))
      .slice(-14);
  }, [cityDetail]);

  const apiSuccessKpi = overview?.kpis.find((k) => k.kpi_name === "api_ingestion_success_rate_pct");
  const completenessKpi = overview?.kpis.find((k) => k.kpi_name === "hourly_data_completeness_pct");

  return (
    <AppShell
      title="Environmental Overview"
      subtitle="Unified atmospheric intelligence, live telemetry rings, and top educational risk drivers"
      headerRight={
        <select
          aria-label="Filter overview by city"
          value={selectedCity}
          onChange={(e) => setSelectedCity(e.target.value)}
          className="px-3 py-2 rounded-xl text-xs font-semibold bg-[var(--bg-card)] border border-[var(--border-subtle)]"
        >
          {(overview?.cities || []).map((c) => (
            <option key={c.city} value={c.city}>
              {c.city}
            </option>
          ))}
        </select>
      }
    >
      {error ? <ErrorState message={error} onRetry={loadOverview} /> : null}
      {!overview && !error ? <LoadingGrid cards={4} /> : null}
      {overview && !active ? (
        <EmptyNotice message="PostgreSQL is connected, but no complete daily snapshots exist yet. Run weather_master_pipeline_dag in Airflow to populate overview analytics." />
      ) : null}

      {overview && active ? (
        <>
          {/* 4-Card Summary Row */}
          <section className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
            <KpiCard
              title="Monitored Cities"
              value={overview.summary.total_cities}
              subtitle={`Latest batch: ${overview.summary.latest_batch_date ?? "Unavailable"}`}
              icon={<Activity className="w-4 h-4" />}
              accent="#38BDF8"
            />
            <KpiCard
              title="Avg Max Daily US AQI"
              value={<AnimatedCounter value={overview.summary.avg_max_daily_aqi} decimals={1} />}
              subtitle="Across latest complete 24h day"
              icon={<Wind className="w-4 h-4" />}
              accent="#F59E0B"
            />
            <KpiCard
              title="Mean Surface Temp"
              value={<AnimatedCounter value={overview.summary.avg_temp_c} decimals={1} suffix="°C" />}
              subtitle="All 8 Indian monitoring stations"
              icon={<Thermometer className="w-4 h-4" />}
              accent="#8B5CF6"
            />
            <KpiCard
              title="API Success Rate KPI"
              value={
                apiSuccessKpi?.actual_value !== null && apiSuccessKpi?.actual_value !== undefined
                  ? `${apiSuccessKpi.actual_value.toFixed(1)}%`
                  : "Unavailable"
              }
              subtitle={`Completeness: ${
                completenessKpi?.actual_value !== null && completenessKpi?.actual_value !== undefined
                  ? `${completenessKpi.actual_value.toFixed(1)}%`
                  : "N/A"
              }`}
              icon={<CloudRain className="w-4 h-4" />}
              accent="#22C55E"
              badge={apiSuccessKpi?.kpi_status}
            />
          </section>

          {/* Hero City Telemetry + Circular Rings (Inspired by WeatherNow mockup) */}
          <section className="grid grid-cols-1 lg:grid-cols-12 gap-6">
            <div className="lg:col-span-7 glass-card p-6 flex flex-col justify-between gap-6">
              <div className="flex flex-wrap items-center justify-between gap-4">
                <div className="flex items-center gap-4">
                  <AnimatedWeatherIcon
                    condition={inferWeatherCondition({
                      rainMm: active.live_rain_mm ?? active.rain_sum_mm,
                      windKmh: active.live_wind_kmh ?? active.wind_max_kmh,
                      cloudCoverPct: active.live_cloud_cover_pct ?? active.cloud_cover_mean_pct,
                      aqi: active.live_us_aqi ?? active.aqi_max,
                    })}
                    size={68}
                  />
                  <div>
                    <div className="text-xs uppercase tracking-wider text-[var(--text-muted)]">
                      Selected Station Telemetry
                    </div>
                    <div className="text-4xl font-extrabold">
                      {formatNumber(active.live_temp_c ?? active.temp_mean, 1, "°C")}
                    </div>
                    <div className="text-xs text-[var(--text-secondary)]">
                      {active.city} · Feels like{" "}
                      {formatNumber(active.live_feels_like_c ?? active.apparent_temp_max, 1, "°C")}
                    </div>
                  </div>
                </div>

                <div className="text-right text-xs space-y-1 text-[var(--text-secondary)]">
                  <div>Live: {formatIstTimestamp(active.live_observed_at)}</div>
                  <div>Pressure: {formatNumber(active.live_pressure_hpa ?? active.pressure_mean_hpa, 0, " hPa")}</div>
                  <div>Wind: {formatNumber(active.live_wind_kmh ?? active.wind_max_kmh, 1, " km/h")}</div>
                </div>
              </div>

              <div className="h-56 w-full">
                <ResponsiveContainer width="100%" height="100%">
                  <AreaChart data={chartSeries}>
                    <defs>
                      <linearGradient id="overviewTempGrad" x1="0" y1="0" x2="0" y2="1">
                        <stop offset="5%" stopColor="#8B5CF6" stopOpacity={0.45} />
                        <stop offset="95%" stopColor="#8B5CF6" stopOpacity={0.02} />
                      </linearGradient>
                    </defs>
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
                    <Area
                      type="monotone"
                      dataKey="temp_mean"
                      name="Mean Temp (°C)"
                      stroke="#8B5CF6"
                      strokeWidth={2.5}
                      fill="url(#overviewTempGrad)"
                    />
                    <Area
                      type="monotone"
                      dataKey="apparent_temp_max"
                      name="Max Feels-Like (°C)"
                      stroke="#38BDF8"
                      strokeWidth={1.8}
                      fillOpacity={0}
                    />
                  </AreaChart>
                </ResponsiveContainer>
              </div>
            </div>

            {/* 4 Circular Progress Rings */}
            <div className="lg:col-span-5 grid grid-cols-2 gap-4">
              <RadialMetricRing
                label="Relative Humidity"
                value={active.live_humidity_pct ?? active.humidity_mean}
                max={100}
                unit="%"
                badgeText={(active.humidity_mean ?? 0) >= 80 ? "High" : "Normal"}
                accent="#38BDF8"
              />
              <RadialMetricRing
                label="Cloud Cover"
                value={active.live_cloud_cover_pct ?? active.cloud_cover_mean_pct}
                max={100}
                unit="%"
                badgeText={(active.cloud_cover_mean_pct ?? 0) >= 60 ? "Cloudy" : "Clear"}
                accent="#8B5CF6"
              />
              <RadialMetricRing
                label="UV Index Max"
                value={active.uv_index_max}
                max={12}
                unit=""
                badgeText={(active.uv_index_max ?? 0) >= 8 ? "Very High" : "Moderate"}
                accent="#F59E0B"
              />
              <RadialMetricRing
                label="Data Completeness"
                value={active.data_completeness_pct}
                max={100}
                unit="%"
                badgeText={(active.data_completeness_pct ?? 0) >= 95 ? "Valid" : "Partial"}
                accent="#22C55E"
              />
            </div>
          </section>

          {/* Top Risk Bar + Risk Distribution Donut */}
          <section className="grid grid-cols-1 lg:grid-cols-12 gap-6">
            <div className="lg:col-span-7 glass-card p-6 space-y-4">
              <div className="flex items-center justify-between">
                <h3 className="text-base font-bold flex items-center gap-2">
                  <ShieldAlert className="w-4 h-4 text-[#8B5CF6]" />
                  City Risk Score Ranking (0–9 Scale)
                </h3>
                <span className="text-xs text-[var(--text-muted)]">Educational Index</span>
              </div>
              <div className="h-64">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={overview.cities}>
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
                    <Bar dataKey="risk_score" name="Risk Score" radius={[8, 8, 0, 0]}>
                      {overview.cities.map((entry) => (
                        <Cell key={entry.city} fill={getRiskColor(entry.risk_category)} />
                      ))}
                    </Bar>
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </div>

            <div className="lg:col-span-5 glass-card p-6 space-y-4">
              <h3 className="text-base font-bold">Risk Category Distribution</h3>
              <div className="h-64 flex items-center">
                <ResponsiveContainer width="100%" height="100%">
                  <PieChart>
                    <Pie
                      data={overview.risk_distribution}
                      dataKey="city_count"
                      nameKey="risk_category"
                      innerRadius={56}
                      outerRadius={88}
                      paddingAngle={4}
                    >
                      {overview.risk_distribution.map((d) => (
                        <Cell key={d.risk_category} fill={getRiskColor(d.risk_category)} />
                      ))}
                    </Pie>
                    <Tooltip
                      contentStyle={{
                        backgroundColor: "var(--tooltip-bg)",
                        borderColor: "var(--border-subtle)",
                        borderRadius: "12px",
                        fontSize: "12px",
                      }}
                    />
                  </PieChart>
                </ResponsiveContainer>
              </div>
            </div>
          </section>
        </>
      ) : null}
    </AppShell>
  );
}
