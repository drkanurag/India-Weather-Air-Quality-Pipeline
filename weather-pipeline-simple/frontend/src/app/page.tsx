"use client";

import React, { useCallback, useEffect, useMemo, useState } from "react";
import Link from "next/link";
import {
  Activity,
  ArrowRight,
  BarChart3,
  CloudSun,
  Database,
  GitBranch,
  MapPin,
  ShieldAlert,
  Sparkles,
  Wind,
} from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { ErrorState, KpiCard, LoadingGrid } from "@/components/KpiCard";
import {
  AnimatedCounter,
  AnimatedWeatherIcon,
  AqiGauge,
  inferWeatherCondition,
  RiskMeter,
} from "@/components/WeatherAnimations";
import { fetchApi, formatIstTimestamp, formatNumber, getAqiColor, getRiskColor } from "@/lib/api";
import type { CitySnapshot, KpiMetric } from "@/lib/types";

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
  lookback_days: number;
  generated_at_ist: string;
}

export default function HomePage() {
  const [data, setData] = useState<OverviewResponse | null>(null);
  const [selectedCity, setSelectedCity] = useState<string>("Delhi");
  const [error, setError] = useState<string | null>(null);

  const fetchData = useCallback(() => {
    return fetchApi<OverviewResponse>("/api/v1/overview");
  }, []);

  const applyOverview = (res: OverviewResponse) => {
    setData(res);
    setSelectedCity((prev) =>
      res.cities.length > 0 && !res.cities.some((c) => c.city === prev)
        ? res.cities[0].city
        : prev
    );
  };

  const load = async () => {
    try {
      setError(null);
      const res = await fetchData();
      applyOverview(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to fetch platform overview");
    }
  };

  useEffect(() => {
    let cancelled = false;
    fetchData()
      .then((res) => {
        if (cancelled) return;
        applyOverview(res);
        setError(null);
      })
      .catch((err) => {
        if (cancelled) return;
        setError(err instanceof Error ? err.message : "Failed to fetch platform overview");
      });
    return () => {
      cancelled = true;
    };
  }, [fetchData]);

  const activeCity = useMemo(() => {
    if (!data?.cities?.length) return null;
    return data.cities.find((c) => c.city === selectedCity) || data.cities[0];
  }, [data, selectedCity]);

  const completenessKpi = useMemo(
    () => data?.kpis?.find((k) => k.kpi_name === "hourly_data_completeness_pct"),
    [data]
  );

  return (
    <AppShell
      title="India Weather & Air Quality Intelligence Platform"
      subtitle="Commercial-grade PostgreSQL · Apache Airflow · Open-Meteo · ML Forecasting · Metabase BI"
      headerRight={
        <Link
          href="/overview"
          className="inline-flex items-center gap-1.5 px-3.5 py-2 rounded-xl text-xs font-semibold bg-[#8B5CF6] text-white hover:bg-[#7C3AED] transition shadow-md shadow-violet-500/20"
        >
          Launch Analytics
          <ArrowRight className="w-3.5 h-3.5" />
        </Link>
      }
    >
      {/* Hero Banner */}
      <section className="glass-card p-6 sm:p-8 relative overflow-hidden">
        <div className="absolute -top-24 -right-24 w-72 h-72 rounded-full bg-[#8B5CF6]/15 blur-3xl pointer-events-none" />
        <div className="absolute -bottom-24 -left-16 w-72 h-72 rounded-full bg-[#38BDF8]/15 blur-3xl pointer-events-none" />

        <div className="relative grid grid-cols-1 xl:grid-cols-12 gap-8 items-center">
          <div className="xl:col-span-7 space-y-5">
            <div className="inline-flex items-center gap-2 px-3 py-1 rounded-full border border-[#8B5CF6]/30 bg-[#8B5CF6]/10 text-xs font-semibold text-violet-300">
              <span className="w-2 h-2 rounded-full bg-emerald-400 animate-pulse" />
              Live PostgreSQL + 7 Airflow DAGs + 90-Day Historical Window
            </div>
            <h2 className="text-2xl sm:text-4xl font-extrabold tracking-tight leading-tight">
              Real-Time & Batch Environmental Telemetry Across{" "}
              <span className="bg-gradient-to-r from-[#8B5CF6] to-[#38BDF8] bg-clip-text text-transparent">
                8 Major Indian Cities
              </span>
            </h2>
            <p className="text-sm sm:text-base text-[var(--text-secondary)] max-w-2xl leading-relaxed">
              Combines 90-day daily batch atmospheric analytics with 15-minute Open-Meteo micro-batch polling,
              automated data-quality gating, timestamp-synchronised live matching, city-wise Ridge PM2.5 forecasting,
              and a companion 27-card Metabase BI workspace.
            </p>
            <div className="flex flex-wrap gap-3 pt-1">
              <Link
                href="/map"
                className="inline-flex items-center gap-2 px-4 py-2.5 rounded-xl text-sm font-semibold bg-gradient-to-r from-[#8B5CF6] to-[#6366F1] text-white shadow-lg shadow-violet-500/25 hover:opacity-95 transition"
              >
                <MapPin className="w-4 h-4" />
                Explore India Map
              </Link>
              <Link
                href="/pipeline"
                className="inline-flex items-center gap-2 px-4 py-2.5 rounded-xl text-sm font-semibold border border-[var(--border-subtle)] bg-[var(--bg-card)] hover:border-[#38BDF8]/50 transition"
              >
                <GitBranch className="w-4 h-4 text-[#38BDF8]" />
                Inspect Airflow DAGs
              </Link>
              <Link
                href="/metabase"
                className="inline-flex items-center gap-2 px-4 py-2.5 rounded-xl text-sm font-semibold border border-[var(--border-subtle)] bg-[var(--bg-card)] hover:border-amber-400/50 transition"
              >
                <BarChart3 className="w-4 h-4 text-amber-400" />
                Open Metabase BI
              </Link>
            </div>
          </div>

          {/* Interactive City Spotlight Card */}
          <div className="xl:col-span-5">
            {activeCity ? (
              <div className="rounded-2xl border border-[var(--border-subtle)] bg-black/25 dark:bg-[#0D1021]/90 p-5 space-y-5">
                <div className="flex items-center justify-between gap-2">
                  <div>
                    <div className="text-xs uppercase tracking-wider text-[var(--text-muted)]">
                      Live Spotlight City
                    </div>
                    <div className="text-xl font-bold mt-0.5">{activeCity.city}</div>
                  </div>
                  <select
                    aria-label="Select spotlight city"
                    value={selectedCity}
                    onChange={(e) => setSelectedCity(e.target.value)}
                    className="px-3 py-1.5 rounded-xl text-xs font-semibold bg-[var(--bg-card)] border border-[var(--border-subtle)]"
                  >
                    {data?.cities.map((c) => (
                      <option key={c.city} value={c.city}>
                        {c.city}
                      </option>
                    ))}
                  </select>
                </div>

                <div className="flex items-center justify-between gap-4">
                  <div className="flex items-center gap-4">
                    <AnimatedWeatherIcon
                      condition={inferWeatherCondition({
                        rainMm: activeCity.live_rain_mm ?? activeCity.rain_sum_mm,
                        windKmh: activeCity.live_wind_kmh ?? activeCity.wind_max_kmh,
                        cloudCoverPct: activeCity.live_cloud_cover_pct ?? activeCity.cloud_cover_mean_pct,
                        aqi: activeCity.live_us_aqi ?? activeCity.aqi_max,
                      })}
                      size={64}
                    />
                    <div>
                      <div className="text-3xl font-extrabold">
                        <AnimatedCounter
                          value={activeCity.live_temp_c ?? activeCity.temp_mean}
                          decimals={1}
                          suffix="°C"
                        />
                      </div>
                      <div className="text-xs text-[var(--text-secondary)]">
                        Feels like {formatNumber(activeCity.live_feels_like_c ?? activeCity.apparent_temp_max, 1, "°C")}
                      </div>
                    </div>
                  </div>

                  <AqiGauge
                    aqi={activeCity.live_us_aqi ?? activeCity.aqi_max}
                    city={activeCity.city}
                    sublabel={activeCity.live_us_aqi !== null ? "Live US AQI" : "Daily Max US AQI"}
                  />
                </div>

                <RiskMeter
                  score={activeCity.risk_score}
                  category={activeCity.risk_category}
                  confidence={activeCity.score_confidence}
                />

                <div className="text-[11px] text-[var(--text-muted)] flex items-center justify-between border-t border-[var(--border-subtle)] pt-3">
                  <span>Live sync: {formatIstTimestamp(activeCity.live_observed_at)}</span>
                  <span>Batch day: {activeCity.date}</span>
                </div>
              </div>
            ) : !data && !error ? (
              <div className="h-64 rounded-2xl border border-[var(--border-subtle)] animate-pulse bg-slate-500/10" />
            ) : (
              <div className="rounded-2xl border border-[var(--border-subtle)] bg-black/25 dark:bg-[#0D1021]/90 p-6 space-y-3 text-xs">
                <div className="text-sm font-bold text-[#38BDF8]">Pipeline Connected · Awaiting Initial Batch</div>
                <p className="text-[var(--text-secondary)] leading-relaxed">
                  PostgreSQL and FastAPI are healthy, and no analytical snapshots have been generated yet. Trigger{" "}
                  <code>weather_master_pipeline_dag</code> and <code>weather_live_dag</code> in Apache Airflow to
                  populate live telemetry across all 8 Indian cities.
                </p>
              </div>
            )}
          </div>
        </div>
      </section>

      {error ? <ErrorState message={error} onRetry={load} /> : null}

      {!data && !error ? <LoadingGrid cards={4} /> : null}

      {data ? (
        <>
          {/* Core Summary KPI Strip */}
          <section className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
            <KpiCard
              title="Monitored Cities"
              value={<AnimatedCounter value={data.summary.total_cities} decimals={0} />}
              subtitle="Delhi · Mumbai · Bengaluru · Chennai +4"
              icon={<MapPin className="w-4 h-4" />}
              accent="#38BDF8"
              badge="100% Target"
            />
            <KpiCard
              title="Avg City-Level Max US AQI"
              value={<AnimatedCounter value={data.summary.avg_max_daily_aqi} decimals={1} />}
              subtitle="Mean across latest complete daily peaks"
              icon={<Wind className="w-4 h-4" />}
              accent={getAqiColor(data.summary.avg_max_daily_aqi)}
              badge="US AQI"
            />
            <KpiCard
              title="Highest Educational Risk"
              value={
                data.summary.highest_risk_score !== null ? `${data.summary.highest_risk_score} / 9` : "Unavailable"
              }
              subtitle={
                data.top_risk_cities[0]
                  ? `Top city: ${data.top_risk_cities[0].city} (${data.top_risk_cities[0].risk_category})`
                  : "Awaiting scoring batch"
              }
              icon={<ShieldAlert className="w-4 h-4" />}
              accent={getRiskColor(data.top_risk_cities[0]?.risk_category)}
              badge={data.top_risk_cities[0]?.risk_category}
            />
            <KpiCard
              title="Hourly Completeness KPI"
              value={
                completenessKpi?.actual_value !== null && completenessKpi?.actual_value !== undefined
                  ? `${completenessKpi.actual_value.toFixed(1)}%`
                  : "Unavailable"
              }
              subtitle={`Target >= ${completenessKpi?.target_value ?? 95}% · ${data.lookback_days}d window`}
              icon={<Activity className="w-4 h-4" />}
              accent="#22C55E"
              badge={completenessKpi?.kpi_status || "NO_DATA"}
            />
          </section>

          {/* 8-City Watchlist Strip */}
          <section className="glass-card p-6 space-y-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h3 className="text-base font-bold">8-City Live & Daily Watchlist</h3>
                <p className="text-xs text-[var(--text-secondary)]">
                  Click any city card to inspect detailed telemetry, forecasts, and risk contributors.
                </p>
              </div>
              <Link href="/compare" className="text-xs font-semibold text-[#8B5CF6] hover:underline">
                Side-by-side comparison →
              </Link>
            </div>

            <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3.5">
              {data.cities.map((cityRow) => {
                const aqiVal = cityRow.live_us_aqi ?? cityRow.aqi_max;
                const aqiColor = getAqiColor(aqiVal);
                const riskColor = getRiskColor(cityRow.risk_category);
                return (
                  <button
                    key={cityRow.city}
                    type="button"
                    onClick={() => setSelectedCity(cityRow.city)}
                    className={`text-left rounded-2xl p-4 border transition-all ${
                      selectedCity === cityRow.city
                        ? "border-[#8B5CF6] bg-[#8B5CF6]/10 shadow-md"
                        : "border-[var(--border-subtle)] bg-[var(--bg-card)] hover:border-slate-500/40"
                    }`}
                  >
                    <div className="flex items-center justify-between mb-2">
                      <span className="font-bold text-sm">{cityRow.city}</span>
                      <span
                        className="text-[11px] font-bold px-2 py-0.5 rounded-full"
                        style={{ color: riskColor, backgroundColor: `${riskColor}20` }}
                      >
                        Risk {cityRow.risk_score ?? "—"}/9
                      </span>
                    </div>
                    <div className="flex items-baseline justify-between">
                      <span className="text-xl font-extrabold">
                        {formatNumber(cityRow.live_temp_c ?? cityRow.temp_mean, 1, "°C")}
                      </span>
                      <span className="text-xs font-bold" style={{ color: aqiColor }}>
                        US AQI {aqiVal !== null ? Math.round(aqiVal) : "N/A"}
                      </span>
                    </div>
                    <div className="mt-2 h-1.5 rounded-full bg-[var(--ring-track)] overflow-hidden">
                      <div
                        className="h-full rounded-full transition-all duration-500"
                        style={{
                          width: `${Math.min(100, Math.max(8, ((aqiVal ?? 0) / 300) * 100))}%`,
                          backgroundColor: aqiColor,
                        }}
                      />
                    </div>
                    <div className="mt-2 flex justify-between text-[11px] text-[var(--text-muted)]">
                      <span>PM2.5: {formatNumber(cityRow.live_pm25 ?? cityRow.pm25_mean, 1)}</span>
                      <span>Comp: {formatNumber(cityRow.data_completeness_pct, 0, "%")}</span>
                    </div>
                  </button>
                );
              })}
            </div>
          </section>

          {/* Platform Capabilities Quick Grid */}
          <section className="grid grid-cols-1 md:grid-cols-3 gap-4">
            <Link href="/forecasts" className="glass-card p-5 hover:border-[#8B5CF6]/50 transition group">
              <div className="flex items-center gap-3 mb-2">
                <Sparkles className="w-5 h-5 text-[#8B5CF6]" />
                <h4 className="font-bold text-sm">ML PM2.5 & 7-Day Weather Forecast</h4>
              </div>
              <p className="text-xs text-[var(--text-secondary)] leading-relaxed">
                City-wise Ridge Regression vs persistence baseline using strict chronological train/validation/test splits.
              </p>
            </Link>
            <Link href="/quality" className="glass-card p-5 hover:border-[#38BDF8]/50 transition group">
              <div className="flex items-center gap-3 mb-2">
                <Database className="w-5 h-5 text-[#38BDF8]" />
                <h4 className="font-bold text-sm">Data Quality Gating & 8 KPIs</h4>
              </div>
              <p className="text-xs text-[var(--text-secondary)] leading-relaxed">
                Audits 24h expected density, physical bounds, pre-dedup duplicates, and timestamp-sync deltas every run.
              </p>
            </Link>
            <Link href="/live-weather" className="glass-card p-5 hover:border-emerald-400/50 transition group">
              <div className="flex items-center gap-3 mb-2">
                <CloudSun className="w-5 h-5 text-emerald-400" />
                <h4 className="font-bold text-sm">15-Min Micro-Batch Telemetry</h4>
              </div>
              <p className="text-xs text-[var(--text-secondary)] leading-relaxed">
                Transparently distinguishes Open-Meteo 15-minute polling from streaming, surfacing stale or mismatched readings.
              </p>
            </Link>
          </section>
        </>
      ) : null}
    </AppShell>
  );
}
