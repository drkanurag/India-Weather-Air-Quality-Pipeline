"use client";

import React, { useCallback, useEffect, useMemo, useState } from "react";
import {
  Area,
  AreaChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { History } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { EmptyNotice, ErrorState, LoadingGrid } from "@/components/KpiCard";
import { fetchApi, formatNumber } from "@/lib/api";
import type { CitySnapshot } from "@/lib/types";

interface HistoryResponse {
  total: number;
  date_bounds: { min_date: string | null; max_date: string | null };
  rows: CitySnapshot[];
}

export default function HistoryPage() {
  const [city, setCity] = useState("Delhi");
  const [startDate, setStartDate] = useState("");
  const [endDate, setEndDate] = useState("");
  const [data, setData] = useState<HistoryResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  const fetchData = useCallback(() => {
    const params = new URLSearchParams();
    if (city !== "All") params.set("city", city);
    if (startDate) params.set("start_date", startDate);
    if (endDate) params.set("end_date", endDate);
    params.set("limit", "180");
    return fetchApi<HistoryResponse>(`/api/v1/history?${params.toString()}`);
  }, [city, startDate, endDate]);

  const load = async () => {
    try {
      setError(null);
      const res = await fetchData();
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load historical records");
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
        setError(err instanceof Error ? err.message : "Failed to load historical records");
      });
    return () => {
      cancelled = true;
    };
  }, [fetchData]);

  const orderedSeries = useMemo(() => {
    if (!data?.rows) return [];
    return [...data.rows].reverse();
  }, [data]);

  return (
    <AppShell
      title="Historical Archive Explorer"
      subtitle="90-day verified daily weather & air quality time-series stored in PostgreSQL"
    >
      <section className="glass-card p-5 flex flex-wrap items-end gap-4">
        <div>
          <label className="block text-[11px] uppercase text-[var(--text-muted)] mb-1">City</label>
          <select
            aria-label="Filter history by city"
            value={city}
            onChange={(e) => setCity(e.target.value)}
            className="px-3 py-2 rounded-xl text-xs font-semibold bg-[var(--bg-card)] border border-[var(--border-subtle)]"
          >
            <option value="All">All Cities</option>
            {["Delhi", "Mumbai", "Bengaluru", "Chennai", "Kolkata", "Hyderabad", "Pune", "Ahmedabad"].map(
              (c) => (
                <option key={c} value={c}>
                  {c}
                </option>
              )
            )}
          </select>
        </div>

        <div>
          <label className="block text-[11px] uppercase text-[var(--text-muted)] mb-1">Start Date</label>
          <input
            type="date"
            value={startDate}
            onChange={(e) => setStartDate(e.target.value)}
            className="px-3 py-2 rounded-xl text-xs bg-[var(--bg-card)] border border-[var(--border-subtle)]"
          />
        </div>

        <div>
          <label className="block text-[11px] uppercase text-[var(--text-muted)] mb-1">End Date</label>
          <input
            type="date"
            value={endDate}
            onChange={(e) => setEndDate(e.target.value)}
            className="px-3 py-2 rounded-xl text-xs bg-[var(--bg-card)] border border-[var(--border-subtle)]"
          />
        </div>

        {data?.date_bounds ? (
          <div className="ml-auto text-xs text-[var(--text-muted)] flex items-center gap-1.5">
            <History className="w-4 h-4 text-[#38BDF8]" />
            {data.date_bounds.min_date
              ? `Archive range: ${data.date_bounds.min_date} to ${data.date_bounds.max_date} (${data.total} rows)`
              : "Archive range: Pending initial batch (0 rows)"}
          </div>
        ) : null}
      </section>

      {error ? <ErrorState message={error} onRetry={load} /> : null}
      {!data && !error ? <LoadingGrid cards={4} /> : null}
      {data && data.rows.length === 0 ? (
        <EmptyNotice message="No historical rows match the selected filters or initial Airflow batch has not completed yet." />
      ) : null}

      {data && data.rows.length > 0 ? (
        <>
          <section className="glass-card p-6 space-y-4">
            <h3 className="text-base font-bold">
              {city === "All" ? "Multi-City Sample" : city} Temperature & PM2.5 Historical Trajectory
            </h3>
            <div className="h-80">
              <ResponsiveContainer width="100%" height="100%">
                <AreaChart data={orderedSeries}>
                  <defs>
                    <linearGradient id="histPmGrad" x1="0" y1="0" x2="0" y2="1">
                      <stop offset="5%" stopColor="#8B5CF6" stopOpacity={0.4} />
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
                  <Legend wrapperStyle={{ fontSize: "12px" }} />
                  <Area
                    type="monotone"
                    dataKey="pm25_mean"
                    name="PM2.5 (µg/m³)"
                    stroke="#8B5CF6"
                    fill="url(#histPmGrad)"
                  />
                  <Area
                    type="monotone"
                    dataKey="temp_mean"
                    name="Mean Temp (°C)"
                    stroke="#38BDF8"
                    fillOpacity={0}
                  />
                </AreaChart>
              </ResponsiveContainer>
            </div>
          </section>

          <section className="glass-card p-6 overflow-x-auto">
            <h3 className="text-base font-bold mb-4">Historical Daily Records (Latest 50 Displayed)</h3>
            <table className="w-full text-xs text-left">
              <thead className="text-[var(--text-muted)] border-b border-[var(--border-subtle)]">
                <tr>
                  <th className="py-2.5 pr-4">Date</th>
                  <th className="py-2.5 pr-4">City</th>
                  <th className="py-2.5 pr-4">Temp Mean</th>
                  <th className="py-2.5 pr-4">Rain Sum</th>
                  <th className="py-2.5 pr-4">PM2.5</th>
                  <th className="py-2.5 pr-4">PM2.5 7d Avg</th>
                  <th className="py-2.5 pr-4">US AQI Max</th>
                  <th className="py-2.5">Completeness</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[var(--border-subtle)]">
                {data.rows.slice(0, 50).map((row) => (
                  <tr key={`${row.date}-${row.city}`} className="hover:bg-white/5">
                    <td className="py-2 pr-4 font-mono">{row.date}</td>
                    <td className="py-2 pr-4 font-semibold">{row.city}</td>
                    <td className="py-2 pr-4">{formatNumber(row.temp_mean, 1, "°C")}</td>
                    <td className="py-2 pr-4">{formatNumber(row.rain_sum_mm, 1, " mm")}</td>
                    <td className="py-2 pr-4">{formatNumber(row.pm25_mean, 1)}</td>
                    <td className="py-2 pr-4">{formatNumber(row.pm25_7d_avg, 1)}</td>
                    <td className="py-2 pr-4">{row.aqi_max ?? "N/A"}</td>
                    <td className="py-2">{formatNumber(row.data_completeness_pct, 1, "%")}</td>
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
