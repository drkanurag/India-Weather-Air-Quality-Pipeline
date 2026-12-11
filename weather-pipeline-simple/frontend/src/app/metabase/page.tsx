"use client";

import React, { useEffect, useState } from "react";
import { BarChart3, CheckCircle2, ExternalLink, RefreshCw, ShieldCheck } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { fetchApi } from "@/lib/api";

interface PipelineLinks {
  links: { airflow_url: string; metabase_url: string };
  metabase_summary: { total_cards: number; filters: string[]; auto_refresh_minutes: number };
}

export default function MetabaseHubPage() {
  const [info, setInfo] = useState<PipelineLinks | null>(null);
  const [showEmbed, setShowEmbed] = useState(false);

  useEffect(() => {
    fetchApi<PipelineLinks>("/api/v1/pipeline")
      .then(setInfo)
      .catch(() => null);
  }, []);

  const metabaseUrl = info?.links?.metabase_url || "http://127.0.0.1:3000";

  return (
    <AppShell
      title="Metabase BI Hub (Companion Analytics)"
      subtitle="Preserves the full 27-card Metabase dashboard alongside this custom commercial frontend"
      headerRight={
        <a
          href={metabaseUrl}
          target="_blank"
          rel="noopener noreferrer"
          className="inline-flex items-center gap-1.5 px-3.5 py-2 rounded-xl text-xs font-semibold bg-[#8B5CF6] text-white hover:bg-[#7C3AED] transition"
        >
          Open Metabase in New Tab
          <ExternalLink className="w-3.5 h-3.5" />
        </a>
      }
    >
      <section className="glass-card p-6 grid grid-cols-1 lg:grid-cols-12 gap-6 items-center">
        <div className="lg:col-span-8 space-y-3">
          <div className="inline-flex items-center gap-2 px-3 py-1 rounded-full bg-emerald-500/15 text-emerald-400 text-xs font-semibold">
            <ShieldCheck className="w-4 h-4" />
            Read-Only Database Role: metabase_ro
          </div>
          <h2 className="text-2xl font-extrabold">India Environmental Intelligence Dashboard</h2>
          <p className="text-sm text-[var(--text-secondary)] leading-relaxed">
            Metabase runs in parallel with this React platform on port <code>3000</code>, connected to PostgreSQL
            database <code>weather_pipeline_db</code> with automatic 5-minute refresh (<code>#refresh=300</code>) and
            timezone locked to <code>Asia/Kolkata</code>.
          </p>
          <div className="flex flex-wrap gap-3 pt-2">
            <button
              type="button"
              onClick={() => setShowEmbed((prev) => !prev)}
              className="px-4 py-2 rounded-xl text-xs font-semibold bg-[#38BDF8] text-slate-950 hover:opacity-90 transition"
            >
              {showEmbed ? "Hide Live Metabase Preview" : "Load Embedded Metabase Workspace"}
            </button>
            <a
              href={metabaseUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1.5 px-4 py-2 rounded-xl text-xs font-semibold border border-[var(--border-subtle)] hover:bg-white/5 transition"
            >
              Launch Full Screen ({metabaseUrl})
              <ExternalLink className="w-3.5 h-3.5" />
            </a>
          </div>
        </div>

        <div className="lg:col-span-4 space-y-2.5 text-xs">
          <div className="p-3.5 rounded-xl bg-white/5 border border-[var(--border-subtle)] flex items-center justify-between">
            <span className="flex items-center gap-2 font-semibold">
              <BarChart3 className="w-4 h-4 text-[#8B5CF6]" /> Dashboard Cards
            </span>
            <span className="font-extrabold">{info?.metabase_summary.total_cards ?? 27}</span>
          </div>
          <div className="p-3.5 rounded-xl bg-white/5 border border-[var(--border-subtle)] flex items-center justify-between">
            <span className="flex items-center gap-2 font-semibold">
              <RefreshCw className="w-4 h-4 text-emerald-400" /> Auto-Refresh
            </span>
            <span className="font-extrabold">{info?.metabase_summary.auto_refresh_minutes ?? 5} Minutes</span>
          </div>
          <div className="p-3.5 rounded-xl bg-white/5 border border-[var(--border-subtle)] space-y-1">
            <div className="font-semibold flex items-center gap-2">
              <CheckCircle2 className="w-4 h-4 text-[#38BDF8]" /> Configured Field Filters (4)
            </div>
            <div className="text-[var(--text-muted)]">
              {(info?.metabase_summary.filters || ["City", "Date Range", "Risk Category", "AQI Category"]).join(
                " · "
              )}
            </div>
          </div>
        </div>
      </section>

      {showEmbed ? (
        <section className="glass-card p-3 space-y-2">
          <div className="text-xs text-[var(--text-muted)] px-2 flex justify-between">
            <span>Embedded Metabase Session (note: Metabase X-Frame options apply outside same-origin)</span>
            <a href={metabaseUrl} target="_blank" rel="noopener noreferrer" className="text-[#38BDF8] hover:underline">
              Open externally if blank →
            </a>
          </div>
          <iframe
            title="Metabase India Environmental Intelligence Dashboard"
            src={metabaseUrl}
            className="w-full h-[720px] rounded-xl border border-[var(--border-subtle)] bg-white"
          />
        </section>
      ) : null}

      <section className="glass-card p-6 grid grid-cols-1 md:grid-cols-3 gap-4 text-xs">
        <div className="p-4 rounded-xl bg-white/5 border border-[var(--border-subtle)] space-y-1.5">
          <div className="font-bold text-sm text-[#8B5CF6]">KPI & Headline Cards (8)</div>
          <p className="text-[var(--text-secondary)] leading-relaxed">
            Monitored cities count, mean daily max US AQI, highest risk score, highest-risk city, mean surface temp,
            API success rate, data completeness %, and latest refresh timestamp.
          </p>
        </div>
        <div className="p-4 rounded-xl bg-white/5 border border-[var(--border-subtle)] space-y-1.5">
          <div className="font-bold text-sm text-[#38BDF8]">Core & Analytical Visuals (15)</div>
          <p className="text-[var(--text-secondary)] leading-relaxed">
            Top-risk cities, latest snapshot table, AQI trend, stacked risk breakdown, live 24h temp & AQI, PM2.5 vs
            PM10 grouped bar, Temp vs AQI scatter, rainfall bar, risk donut, weekly matrix, 7d forecast, PM2.5 ML
            comparison, and anomalies.
          </p>
        </div>
        <div className="p-4 rounded-xl bg-white/5 border border-[var(--border-subtle)] space-y-1.5">
          <div className="font-bold text-sm text-emerald-400]">Data Quality & KPI Section (4)</div>
          <p className="text-[var(--text-secondary)] leading-relaxed">
            Completeness trend by city, data quality status summary, API ingestion telemetry table, and pipeline KPI
            scorecard against targets.
          </p>
        </div>
      </section>
    </AppShell>
  );
}
