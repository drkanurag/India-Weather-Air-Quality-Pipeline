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
import { AlertTriangle, CheckCircle2, Sparkles } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { EmptyNotice, ErrorState, LoadingGrid } from "@/components/KpiCard";
import { fetchApi, formatNumber } from "@/lib/api";
import type { Pm25Forecast } from "@/lib/types";

interface Forecast7DayRow {
  forecast_date: string;
  city: string;
  temperature_2m_max: number | null;
  temperature_2m_min: number | null;
  apparent_temperature_max: number | null;
  precipitation_sum: number | null;
  wind_speed_10m_max: number | null;
  is_forecast: boolean;
}

interface AnomalyRow {
  date: string;
  city: string;
  metric_name: string;
  observed_value: number;
  baseline_mean: number;
  z_score: number;
  anomaly_direction: string;
}

interface ForecastsResponse {
  availability: {
    weather_7d_forecast: boolean;
    city_pm25_forecasts: boolean;
    city_environmental_anomalies: boolean;
  };
  weather_7d_forecast: Forecast7DayRow[];
  pm25_ml_forecasts: Pm25Forecast[];
  anomalies: AnomalyRow[];
}

export default function ForecastsPage() {
  const [data, setData] = useState<ForecastsResponse | null>(null);
  const [selectedCity, setSelectedCity] = useState("Delhi");
  const [error, setError] = useState<string | null>(null);

  const fetchData = useCallback(() => {
    return fetchApi<ForecastsResponse>("/api/v1/forecasts");
  }, []);

  const load = async () => {
    try {
      setError(null);
      const res = await fetchData();
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load ML forecasts");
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
        setError(err instanceof Error ? err.message : "Failed to load ML forecasts");
      });
    return () => {
      cancelled = true;
    };
  }, [fetchData]);

  const city7Day = useMemo(
    () =>
      (data?.weather_7d_forecast || [])
        .filter((r) => r.city === selectedCity)
        .sort((a, b) => a.forecast_date.localeCompare(b.forecast_date)),
    [data, selectedCity]
  );

  return (
    <AppShell
      title="ML PM2.5 Forecasting & 7-Day Weather"
      subtitle="Chronological city-wise model selection (Ridge vs persistence/7d baselines) & Z-score anomaly feed"
      headerRight={
        <select
          aria-label="Select 7-day forecast city"
          value={selectedCity}
          onChange={(e) => setSelectedCity(e.target.value)}
          className="px-3 py-2 rounded-xl text-xs font-semibold bg-[var(--bg-card)] border border-[var(--border-subtle)]"
        >
          {["Delhi", "Mumbai", "Bengaluru", "Chennai", "Kolkata", "Hyderabad", "Pune", "Ahmedabad"].map(
            (c) => (
              <option key={c} value={c}>
                {c}
              </option>
            )
          )}
        </select>
      }
    >
      {error ? <ErrorState message={error} onRetry={load} /> : null}
      {!data && !error ? <LoadingGrid cards={4} /> : null}

      {data ? (
        <>
          <section className="glass-card p-6 space-y-4">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h3 className="text-base font-bold flex items-center gap-2">
                  <Sparkles className="w-4 h-4 text-[#8B5CF6]" />
                  Next-Day PM2.5 Forecast vs Persistence Baseline
                </h3>
                <p className="text-xs text-[var(--text-secondary)]">
                  Untouched chronological test-split evaluation (`city_pm25_forecasts`, labeled clearly as forecast vs observed)
                </p>
              </div>
            </div>

            {data.pm25_ml_forecasts.length === 0 ? (
              <EmptyNotice message="No ML forecasts persisted yet. Run weather_forecast_analytics_dag to generate city-wise predictions." />
            ) : (
              <>
                <div className="h-72">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={data.pm25_ml_forecasts}>
                      <CartesianGrid strokeDasharray="3 3" stroke="var(--border-subtle)" />
                      <XAxis dataKey="city" tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
                      <YAxis tick={{ fontSize: 11, fill: "var(--text-muted)" }} unit=" MAE" />
                      <Tooltip
                        contentStyle={{
                          backgroundColor: "var(--tooltip-bg)",
                          borderColor: "var(--border-subtle)",
                          borderRadius: "12px",
                          fontSize: "12px",
                        }}
                      />
                      <Legend wrapperStyle={{ fontSize: "12px" }} />
                      <Bar dataKey="model_mae" name="Selected Model MAE" fill="#8B5CF6" radius={[6, 6, 0, 0]} />
                      <Bar dataKey="baseline_mae" name="Persistence Baseline MAE" fill="#38BDF8" radius={[6, 6, 0, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>

                <div className="overflow-x-auto pt-2">
                  <table className="w-full text-xs text-left">
                    <thead className="text-[var(--text-muted)] border-b border-[var(--border-subtle)]">
                      <tr>
                        <th className="py-2.5 pr-4">City</th>
                        <th className="py-2.5 pr-4">Forecast Date</th>
                        <th className="py-2.5 pr-4">Selected Model</th>
                        <th className="py-2.5 pr-4">Predicted PM2.5</th>
                        <th className="py-2.5 pr-4">Baseline PM2.5</th>
                        <th className="py-2.5 pr-4">Test MAE</th>
                        <th className="py-2.5 pr-4">Test RMSE</th>
                        <th className="py-2.5">Beats Baseline</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[var(--border-subtle)]">
                      {data.pm25_ml_forecasts.map((row) => (
                        <tr key={row.city} className="hover:bg-white/5">
                          <td className="py-2.5 pr-4 font-bold">{row.city}</td>
                          <td className="py-2.5 pr-4 font-mono">{row.forecast_date}</td>
                          <td className="py-2.5 pr-4">{row.model_name}</td>
                          <td className="py-2.5 pr-4 font-bold text-[#8B5CF6]">
                            {row.predicted_pm25.toFixed(1)} µg/m³
                          </td>
                          <td className="py-2.5 pr-4">{row.persistence_baseline_pm25.toFixed(1)} µg/m³</td>
                          <td className="py-2.5 pr-4">{row.model_mae.toFixed(2)}</td>
                          <td className="py-2.5 pr-4">{row.model_rmse.toFixed(2)}</td>
                          <td className="py-2.5">
                            {row.beats_baseline ? (
                              <span className="inline-flex items-center gap-1 text-emerald-400 font-semibold">
                                <CheckCircle2 className="w-3.5 h-3.5" /> Yes
                              </span>
                            ) : (
                              <span className="text-[var(--text-muted)]">No (Baseline Used/Tied)</span>
                            )}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </>
            )}
          </section>

          <section className="grid grid-cols-1 lg:grid-cols-12 gap-6">
            <div className="lg:col-span-7 glass-card p-6 space-y-4">
              <h3 className="text-base font-bold">7-Day Weather Forecast — {selectedCity}</h3>
              {city7Day.length === 0 ? (
                <EmptyNotice message={`No 7-day weather forecast records found for ${selectedCity}.`} />
              ) : (
                <div className="h-72">
                  <ResponsiveContainer width="100%" height="100%">
                    <LineChart data={city7Day}>
                      <CartesianGrid strokeDasharray="3 3" stroke="var(--border-subtle)" />
                      <XAxis dataKey="forecast_date" tick={{ fontSize: 11, fill: "var(--text-muted)" }} />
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
                      <Line type="monotone" dataKey="temperature_2m_max" name="Max Temp (°C)" stroke="#F97316" strokeWidth={2.5} />
                      <Line type="monotone" dataKey="temperature_2m_min" name="Min Temp (°C)" stroke="#38BDF8" strokeWidth={2.5} />
                    </LineChart>
                  </ResponsiveContainer>
                </div>
              )}
            </div>

            <div className="lg:col-span-5 glass-card p-6 space-y-4">
              <h3 className="text-base font-bold flex items-center gap-2">
                <AlertTriangle className="w-4 h-4 text-amber-400" />
                Recent Z-Score Environmental Anomalies
              </h3>
              {data.anomalies.length === 0 ? (
                <EmptyNotice message="No statistically significant Z-score spikes detected in the recent window." />
              ) : (
                <div className="space-y-2.5 max-h-72 overflow-y-auto pr-1">
                  {data.anomalies.slice(0, 12).map((anom, idx) => (
                    <div
                      key={`${anom.date}-${anom.city}-${anom.metric_name}-${idx}`}
                      className="p-3 rounded-xl border border-[var(--border-subtle)] bg-white/5 text-xs flex items-center justify-between gap-2"
                    >
                      <div>
                        <div className="font-bold">
                          {anom.city} · {anom.metric_name}
                        </div>
                        <div className="text-[var(--text-muted)]">
                          {anom.date} · Obs: {formatNumber(anom.observed_value, 1)} vs Base:{" "}
                          {formatNumber(anom.baseline_mean, 1)}
                        </div>
                      </div>
                      <span className="px-2.5 py-1 rounded-full font-bold bg-amber-500/20 text-amber-300 shrink-0">
                        z = {anom.z_score.toFixed(2)} ({anom.anomaly_direction})
                      </span>
                    </div>
                  ))}
                </div>
              )}
            </div>
          </section>
        </>
      ) : null}
    </AppShell>
  );
}
