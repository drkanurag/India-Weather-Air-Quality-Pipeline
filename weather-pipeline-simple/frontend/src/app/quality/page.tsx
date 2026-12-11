"use client";

import React, { useCallback, useEffect, useState } from "react";
import { Activity, AlertTriangle, CheckCircle2, XCircle } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { EmptyNotice, ErrorState, KpiCard, LoadingGrid } from "@/components/KpiCard";
import { fetchApi, formatIstTimestamp, formatNumber } from "@/lib/api";
import type { KpiMetric } from "@/lib/types";

interface QualityReportRow {
  report_date: string;
  city: string;
  dataset_name: string;
  expected_complete_day_rows: number;
  complete_day_rows: number;
  total_rows: number;
  missing_values_count: number;
  duplicate_records_count: number;
  invalid_values_count?: number;
  out_of_range_count: number;
  completeness_pct: number | null;
  quality_status: string;
  notes: string;
}

interface ApiTelemetryRow {
  recorded_at: string;
  dag_id: string;
  task_id: string;
  dataset_name: string;
  mode: string;
  http_status: number | null;
  processing_status: string;
  success: boolean;
  duration_ms: number;
  records_fetched: number;
  error_reason: string | null;
}

interface QualityResponse {
  kpis: KpiMetric[];
  data_quality_reports: QualityReportRow[];
  recent_api_metrics: ApiTelemetryRow[];
}

export default function QualityPage() {
  const [data, setData] = useState<QualityResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  const fetchData = useCallback(() => {
    return fetchApi<QualityResponse>("/api/v1/quality");
  }, []);

  const load = async () => {
    try {
      setError(null);
      const res = await fetchData();
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load data quality & KPIs");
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
        setError(err instanceof Error ? err.message : "Failed to load data quality & KPIs");
      });
    return () => {
      cancelled = true;
    };
  }, [fetchData]);

  const statusBadge = (status: string) => {
    if (status === "PASS" || status === "MET") return "#22C55E";
    if (status === "WARN" || status === "NEAR_TARGET") return "#F59E0B";
    return "#EF4444";
  };

  return (
    <AppShell
      title="Data Quality & 8 Technical KPIs"
      subtitle="Live PostgreSQL SLA measurement vs targets — never fabricated or hardcoded"
    >
      {error ? <ErrorState message={error} onRetry={load} /> : null}
      {!data && !error ? <LoadingGrid cards={4} /> : null}
      {data && data.kpis.length === 0 && data.data_quality_reports.length === 0 ? (
        <EmptyNotice message="No KPI or data-quality reports recorded yet. Execute weather_master_pipeline_dag in Airflow to populate quality & KPI telemetry." />
      ) : null}

      {data && (data.kpis.length > 0 || data.data_quality_reports.length > 0) ? (
        <>
          <section className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
            {data.kpis.map((kpi) => (
              <KpiCard
                key={kpi.kpi_name}
                title={kpi.kpi_name.replaceAll("_", " ")}
                value={
                  kpi.actual_value !== null && kpi.actual_value !== undefined
                    ? `${kpi.actual_value.toFixed(1)} ${kpi.unit}`
                    : "Unavailable"
                }
                subtitle={`Target: ${kpi.target_value} ${kpi.unit} · ${kpi.source_table}`}
                icon={<Activity className="w-4 h-4" />}
                accent={statusBadge(kpi.kpi_status)}
                badge={kpi.kpi_status}
              />
            ))}
          </section>

          <section className="glass-card p-6 overflow-x-auto space-y-3">
            <h3 className="text-base font-bold">Latest City-Wise Data Quality Gate Report (`weather_data_quality_dag`)</h3>
            <table className="w-full text-xs text-left">
              <thead className="text-[var(--text-muted)] border-b border-[var(--border-subtle)]">
                <tr>
                  <th className="py-2.5 pr-4">Report Date</th>
                  <th className="py-2.5 pr-4">Dataset</th>
                  <th className="py-2.5 pr-4">City</th>
                  <th className="py-2.5 pr-4">Complete / Expected</th>
                  <th className="py-2.5 pr-4">Duplicates</th>
                  <th className="py-2.5 pr-4">Out-of-Range</th>
                  <th className="py-2.5 pr-4">Completeness</th>
                  <th className="py-2.5">Status</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[var(--border-subtle)]">
                {data.data_quality_reports.slice(0, 32).map((row, i) => (
                  <tr key={`${row.report_date}-${row.dataset_name}-${row.city}-${i}`} className="hover:bg-white/5">
                    <td className="py-2 pr-4 font-mono">{row.report_date}</td>
                    <td className="py-2 pr-4">{row.dataset_name}</td>
                    <td className="py-2 pr-4 font-semibold">{row.city}</td>
                    <td className="py-2 pr-4">
                      {row.complete_day_rows} / {row.expected_complete_day_rows}
                    </td>
                    <td className="py-2 pr-4">{row.duplicate_records_count}</td>
                    <td className="py-2 pr-4">{row.out_of_range_count}</td>
                    <td className="py-2 pr-4">{formatNumber(row.completeness_pct, 1, "%")}</td>
                    <td className="py-2">
                      <span
                        className="px-2 py-0.5 rounded-full font-bold text-[11px]"
                        style={{
                          color: statusBadge(row.quality_status),
                          backgroundColor: `${statusBadge(row.quality_status)}20`,
                        }}
                      >
                        {row.quality_status}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </section>

          <section className="glass-card p-6 overflow-x-auto space-y-3">
            <h3 className="text-base font-bold">Recent Open-Meteo Ingestion Telemetry (`pipeline_api_metrics`)</h3>
            <table className="w-full text-xs text-left">
              <thead className="text-[var(--text-muted)] border-b border-[var(--border-subtle)]">
                <tr>
                  <th className="py-2.5 pr-4">Recorded (IST)</th>
                  <th className="py-2.5 pr-4">DAG</th>
                  <th className="py-2.5 pr-4">Dataset (Mode)</th>
                  <th className="py-2.5 pr-4">HTTP</th>
                  <th className="py-2.5 pr-4">Latency</th>
                  <th className="py-2.5 pr-4">Records</th>
                  <th className="py-2.5">Stage Outcome</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[var(--border-subtle)]">
                {data.recent_api_metrics.slice(0, 16).map((m, idx) => (
                  <tr key={`${m.recorded_at}-${idx}`} className="hover:bg-white/5">
                    <td className="py-2 pr-4 whitespace-nowrap">{formatIstTimestamp(m.recorded_at)}</td>
                    <td className="py-2 pr-4 font-mono">{m.dag_id}</td>
                    <td className="py-2 pr-4">
                      {m.dataset_name} ({m.mode})
                    </td>
                    <td className="py-2 pr-4">{m.http_status ?? "ERR"}</td>
                    <td className="py-2 pr-4">{formatNumber(m.duration_ms, 0, " ms")}</td>
                    <td className="py-2 pr-4">{m.records_fetched}</td>
                    <td className="py-2">
                      {m.success ? (
                        <span className="inline-flex items-center gap-1 text-emerald-400 font-semibold">
                          <CheckCircle2 className="w-3.5 h-3.5" /> {m.processing_status}
                        </span>
                      ) : (
                        <span className="inline-flex items-center gap-1 text-red-400 font-semibold">
                          {m.http_status === 429 ? (
                            <AlertTriangle className="w-3.5 h-3.5" />
                          ) : (
                            <XCircle className="w-3.5 h-3.5" />
                          )}
                          {m.error_reason || m.processing_status}
                        </span>
                      )}
                    </td>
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
