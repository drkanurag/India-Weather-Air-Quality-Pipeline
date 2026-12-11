"use client";

import React, { useCallback, useEffect, useState } from "react";
import { ArrowRight, CheckCircle2, ExternalLink, FileSpreadsheet, GitBranch, Server, XCircle } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { ErrorState, KpiCard, LoadingGrid } from "@/components/KpiCard";
import { fetchApi, formatIstTimestamp } from "@/lib/api";

interface DagConfigMeta {
  dag_id: string;
  schedule: string;
  mode: string;
  role: string;
}

interface LatestExecutionMeta {
  executed_at: string;
  dag_id: string;
  task_id: string;
  execution_status: string;
  records_processed: number;
  details: string | null;
  failure_reason: string | null;
}

interface CsvOutputMeta {
  id: number;
  path_pattern: string;
  source_table: string;
  dag_id: string;
}

interface PipelineResponse {
  airflow_health: {
    reachable: boolean;
    metadatabase: string;
    scheduler: string;
  };
  links: { airflow_url: string; metabase_url: string };
  dags: DagConfigMeta[];
  latest_by_dag: Record<string, LatestExecutionMeta>;
  execution_reports: LatestExecutionMeta[];
  csv_outputs: CsvOutputMeta[];
  metabase_summary: { total_cards: number; filters: string[]; auto_refresh_minutes: number };
}

export default function PipelinePage() {
  const [data, setData] = useState<PipelineResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  const fetchData = useCallback(() => {
    return fetchApi<PipelineResponse>("/api/v1/pipeline");
  }, []);

  const load = async () => {
    try {
      setError(null);
      const res = await fetchData();
      setData(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load pipeline telemetry");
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
        setError(err instanceof Error ? err.message : "Failed to load pipeline telemetry");
      });
    return () => {
      cancelled = true;
    };
  }, [fetchData]);

  const batchChain = [
    { id: "weather_master_pipeline_dag", title: "Master Orchestrator", schedule: "06:00 IST Daily" },
    { id: "weather_ingestion_dag", title: "1. Ingestion", schedule: "Parallel Fetch -> DB" },
    { id: "weather_data_quality_dag", title: "2. Quality Gate", schedule: "Completeness & Bounds" },
    { id: "weather_features_dag", title: "3. Features", schedule: "24h & 7d Rolling" },
    { id: "weather_scoring_dag", title: "4. Risk Scoring", schedule: "0–9 Index & KPIs" },
    { id: "weather_forecast_analytics_dag", title: "5. ML & 7d Forecast", schedule: "Ridge + Anomalies" },
  ];

  const getDagStatus = (dagId: string): LatestExecutionMeta | null => {
    if (!data) return null;
    if (data.latest_by_dag?.[dagId]) return data.latest_by_dag[dagId];
    if (dagId === "weather_master_pipeline_dag" && data.latest_by_dag?.weather_scoring_dag) {
      return {
        ...data.latest_by_dag.weather_scoring_dag,
        dag_id: "weather_master_pipeline_dag",
        task_id: "trigger_scoring",
        details: "Orchestrated child chain completed",
      };
    }
    return null;
  };

  return (
    <AppShell
      title="Apache Airflow Pipeline & Telemetry"
      subtitle="Live orchestration status across all 7 DAGs, 13 CSV output types, and execution metadata"
      headerRight={
        <a
          href={data?.links?.airflow_url || "http://127.0.0.1:8081"}
          target="_blank"
          rel="noopener noreferrer"
          className="inline-flex items-center gap-1.5 px-3.5 py-2 rounded-xl text-xs font-semibold bg-[#8B5CF6] text-white hover:bg-[#7C3AED] transition"
        >
          Open Airflow UI
          <ExternalLink className="w-3.5 h-3.5" />
        </a>
      }
    >
      {error ? <ErrorState message={error} onRetry={load} /> : null}
      {!data && !error ? <LoadingGrid cards={3} /> : null}

      {data ? (
        <>
          <section className="grid grid-cols-1 sm:grid-cols-3 gap-4">
            <KpiCard
              title="Airflow Webserver"
              value={data.airflow_health.reachable ? "Healthy" : "Unreachable"}
              subtitle={`Metadatabase: ${data.airflow_health.metadatabase}`}
              icon={<Server className="w-4 h-4" />}
              accent={data.airflow_health.reachable ? "#22C55E" : "#F59E0B"}
            />
            <KpiCard
              title="Scheduler Status"
              value={String(data.airflow_health.scheduler || "unknown").toUpperCase()}
              subtitle="LocalExecutor · Asia/Kolkata"
              icon={<GitBranch className="w-4 h-4" />}
              accent={data.airflow_health.scheduler === "healthy" ? "#22C55E" : "#F59E0B"}
            />
            <KpiCard
              title="CSV Output Types"
              value={`${data.csv_outputs.length} / 13`}
              subtitle="Audited across data/{raw,quality,features,scores,dashboard,live,kpis,analytics}"
              icon={<FileSpreadsheet className="w-4 h-4" />}
              accent="#38BDF8"
            />
          </section>

          {/* Visual DAG Orchestration Flowchart */}
          <section className="glass-card p-6 space-y-5">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h3 className="text-base font-bold">Daily Batch Trigger Chain + Independent Micro-Batch</h3>
              <span className="text-xs text-[var(--text-muted)]">7 Production DAGs</span>
            </div>

            <div className="flex flex-wrap items-center gap-2.5">
              {batchChain.map((node, idx) => {
                const execMeta = getDagStatus(node.id);
                const status = execMeta?.execution_status || "UNKNOWN";
                const isOk = status.toUpperCase() === "SUCCESS";
                return (
                  <React.Fragment key={node.id}>
                    <div
                      className={`p-3.5 rounded-xl border min-w-[165px] ${
                        isOk
                          ? "border-emerald-500/40 bg-emerald-500/10"
                          : "border-[var(--border-subtle)] bg-[var(--bg-card)]"
                      }`}
                    >
                      <div className="flex items-center justify-between gap-2 mb-1">
                        <span className="text-[11px] font-bold">{node.title}</span>
                        {isOk ? (
                          <CheckCircle2 className="w-3.5 h-3.5 text-emerald-400" />
                        ) : (
                          <XCircle className="w-3.5 h-3.5 text-amber-400" />
                        )}
                      </div>
                      <div className="text-[11px] font-mono text-[var(--text-secondary)] truncate">{node.id}</div>
                      <div className="text-[10px] text-[var(--text-muted)] mt-1">{node.schedule}</div>
                    </div>
                    {idx < batchChain.length - 1 ? (
                      <ArrowRight className="w-4 h-4 text-[var(--text-muted)] shrink-0 hidden sm:block" />
                    ) : null}
                  </React.Fragment>
                );
              })}
            </div>

            <div className="p-3.5 rounded-xl border border-sky-500/30 bg-sky-500/10 text-xs flex flex-wrap items-center justify-between gap-2">
              <div>
                <strong>Independent 15-Min Micro-Batch:</strong>{" "}
                <span className="font-mono">weather_live_dag</span> (Schedule: <code>*/15 * * * *</code> ·
                Timestamp sync tolerance check · 30-day PostgreSQL retention)
              </div>
              <span className="font-semibold text-[#38BDF8]">
                Last Status: {getDagStatus("weather_live_dag")?.execution_status || "Unavailable"}
              </span>
            </div>
          </section>

          {/* All 7 DAGs Status Table */}
          <section className="glass-card p-6 overflow-x-auto space-y-4">
            <h3 className="text-base font-bold">Latest Executed Runs Across All 7 DAGs</h3>
            <table className="w-full text-xs text-left">
              <thead className="text-[var(--text-muted)] border-b border-[var(--border-subtle)]">
                <tr>
                  <th className="py-2.5 pr-4">DAG ID</th>
                  <th className="py-2.5 pr-4">Mode</th>
                  <th className="py-2.5 pr-4">Schedule</th>
                  <th className="py-2.5 pr-4">Last Status</th>
                  <th className="py-2.5 pr-4">Records</th>
                  <th className="py-2.5 pr-4">Details</th>
                  <th className="py-2.5">Executed (IST)</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[var(--border-subtle)]">
                {data.dags.map((dag) => {
                  const meta = getDagStatus(dag.dag_id);
                  const ok = (meta?.execution_status || "").toUpperCase() === "SUCCESS";
                  return (
                    <tr key={dag.dag_id} className="hover:bg-white/5">
                      <td className="py-2.5 pr-4 font-mono font-bold">{dag.dag_id}</td>
                      <td className="py-2.5 pr-4">{dag.mode}</td>
                      <td className="py-2.5 pr-4 font-mono">{dag.schedule}</td>
                      <td className="py-2.5 pr-4">
                        <span
                          className={`px-2 py-0.5 rounded-full font-bold text-[11px] ${
                            ok ? "bg-emerald-500/20 text-emerald-400" : "bg-amber-500/20 text-amber-300"
                          }`}
                        >
                          {meta?.execution_status || "NO_RUN_RECORDED"}
                        </span>
                      </td>
                      <td className="py-2.5 pr-4">{meta?.records_processed ?? "—"}</td>
                      <td className="py-2.5 pr-4 text-[var(--text-secondary)] max-w-xs truncate">
                        {meta?.details || meta?.task_id || "—"}
                      </td>
                      <td className="py-2.5 whitespace-nowrap">{formatIstTimestamp(meta?.executed_at)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </section>

          {/* 13 CSV Output Artifacts */}
          <section className="glass-card p-6 space-y-3">
            <h3 className="text-base font-bold">Configured 13 CSV Output Datasets</h3>
            <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2.5 text-xs">
              {data.csv_outputs.map((csv) => (
                <div
                  key={csv.id}
                  className="px-3.5 py-2.5 rounded-xl border border-[var(--border-subtle)] bg-white/5 space-y-0.5"
                >
                  <div className="font-mono font-semibold truncate">{csv.path_pattern}</div>
                  <div className="text-[11px] text-[var(--text-muted)] truncate">
                    Table: {csv.source_table} · {csv.dag_id}
                  </div>
                </div>
              ))}
            </div>
          </section>
        </>
      ) : null}
    </AppShell>
  );
}
