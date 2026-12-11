"use client";

import React, { useCallback, useEffect, useState } from "react";
import {
  AlertTriangle,
  BarChart3,
  CheckCircle2,
  ExternalLink,
  Info,
  RefreshCw,
  ShieldCheck,
  Terminal,
  XCircle,
} from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { ErrorState, LoadingGrid } from "@/components/KpiCard";
import { fetchApi, formatIstTimestamp } from "@/lib/api";
import type { MetabaseStatus } from "@/lib/types";

function getStatusBadge(status: MetabaseStatus | null, error: string | null) {
  if (error || !status) {
    return {
      label: "Status Unknown",
      colorClass: "bg-slate-500/15 text-slate-300 border-slate-500/30",
      icon: Info,
    };
  }
  switch (status.dashboard_status) {
    case "ready":
      return {
        label: "Dashboard Available",
        colorClass: "bg-emerald-500/15 text-emerald-400 border-emerald-500/30",
        icon: CheckCircle2,
      };
    case "starting":
      return {
        label: "Initialising",
        colorClass: "bg-amber-500/15 text-amber-300 border-amber-500/30",
        icon: RefreshCw,
      };
    case "provisioning_required":
      return {
        label: "Provisioning Required",
        colorClass: "bg-orange-500/15 text-orange-300 border-orange-500/30",
        icon: AlertTriangle,
      };
    case "setup_required":
      return {
        label: "Initial Setup Required",
        colorClass: "bg-orange-500/15 text-orange-300 border-orange-500/30",
        icon: AlertTriangle,
      };
    case "authentication_required":
      return {
        label: "Sign In Required",
        colorClass: "bg-amber-500/15 text-amber-300 border-amber-500/30",
        icon: AlertTriangle,
      };
    case "data_not_ready":
      return {
        label: "Pipeline Data Required",
        colorClass: "bg-amber-500/15 text-amber-300 border-amber-500/30",
        icon: AlertTriangle,
      };
    case "offline":
      return {
        label: "Metabase Offline",
        colorClass: "bg-rose-500/15 text-rose-400 border-rose-500/30",
        icon: XCircle,
      };
    default:
      return {
        label: status.dashboard_status === "degraded" ? "Degraded" : "Status Unknown",
        colorClass: "bg-slate-500/15 text-slate-300 border-slate-500/30",
        icon: Info,
      };
  }
}

export default function MetabaseHubPage() {
  const [status, setStatus] = useState<MetabaseStatus | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);

  const fetchStatus = useCallback((forceRefresh = false) => {
    const suffix = forceRefresh ? "?refresh=true" : "";
    return fetchApi<MetabaseStatus>(`/api/v1/metabase/status${suffix}`);
  }, []);

  useEffect(() => {
    let cancelled = false;
    fetchStatus(false)
      .then((res) => {
        if (cancelled) return;
        setStatus(res);
        setError(null);
      })
      .catch(() => {
        if (cancelled) return;
        setError("Unable to verify Metabase availability.");
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [fetchStatus]);

  const loadMetabaseStatus = async () => {
    try {
      setRefreshing(true);
      setError(null);
      const res = await fetchStatus(true);
      setStatus(res);
    } catch {
      setError("Unable to verify Metabase availability.");
    } finally {
      setRefreshing(false);
      setLoading(false);
    }
  };

  const badge = getStatusBadge(status, error);
  const BadgeIcon = badge.icon;
  const isReady = status?.dashboard_status === "ready" && Boolean(status.dashboard_url);
  const homeUrl = status?.metabase_home_url || "http://127.0.0.1:3000";
  const showSetupGuide =
    Boolean(error) ||
    (status !== null &&
      ["provisioning_required", "setup_required", "data_not_ready", "offline", "authentication_required"].includes(
        status.dashboard_status
      ));

  return (
    <AppShell
      title="Metabase BI Hub (Companion Analytics)"
      subtitle="Live Metabase service verification, dynamic dashboard discovery, and read-only analytics access"
      headerRight={
        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            onClick={loadMetabaseStatus}
            disabled={refreshing}
            className="inline-flex items-center gap-1.5 px-3 py-2 rounded-xl text-xs font-semibold border border-[var(--border-subtle)] hover:bg-white/5 transition disabled:opacity-60"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${refreshing ? "animate-spin" : ""}`} />
            Refresh Status
          </button>
          {isReady && status?.dashboard_url ? (
            <a
              href={status.dashboard_url}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1.5 px-3.5 py-2 rounded-xl text-xs font-semibold bg-[#8B5CF6] text-white hover:bg-[#7C3AED] transition"
            >
              Open Environmental Intelligence Dashboard
              <ExternalLink className="w-3.5 h-3.5" />
            </a>
          ) : null}
        </div>
      }
    >
      {loading && !status && !error ? <LoadingGrid cards={3} /> : null}
      {error ? <ErrorState message={error} onRetry={loadMetabaseStatus} /> : null}

      <section className="glass-card p-6 grid grid-cols-1 lg:grid-cols-12 gap-6 items-center">
        <div className="lg:col-span-8 space-y-3">
          <div className="flex flex-wrap items-center gap-2">
            <span
              data-testid="metabase-status-badge"
              className={`inline-flex items-center gap-2 px-3 py-1 rounded-full border text-xs font-semibold ${badge.colorClass}`}
            >
              <BadgeIcon className="w-3.5 h-3.5" />
              {badge.label}
            </span>
            <span className="inline-flex items-center gap-1.5 px-3 py-1 rounded-full bg-emerald-500/10 text-emerald-400 text-xs font-semibold">
              <ShieldCheck className="w-3.5 h-3.5" />
              Read-Only Role: metabase_ro
            </span>
          </div>

          <h2 className="text-2xl font-extrabold">
            {status?.dashboard_name || "India Environmental Intelligence Dashboard"}
          </h2>

          <p className="text-sm text-[var(--text-secondary)] leading-relaxed">
            {status?.message ||
              "Checking live Metabase service health, analytical tables, and dynamically discovered dashboard URL."}
          </p>

          <p className="text-xs text-[var(--text-muted)]">
            Open the complete interactive Metabase dashboard in a new tab. Your existing Metabase authentication
            session will be used where available.
          </p>

          <div className="flex flex-wrap gap-3 pt-2">
            {isReady && status?.dashboard_url ? (
              <a
                href={status.dashboard_url}
                target="_blank"
                rel="noopener noreferrer"
                className="inline-flex items-center gap-2 px-4 py-2.5 rounded-xl text-xs font-semibold bg-[#8B5CF6] text-white hover:bg-[#7C3AED] transition shadow-lg shadow-violet-500/20"
              >
                Open Environmental Intelligence Dashboard
                <ExternalLink className="w-3.5 h-3.5" />
              </a>
            ) : (
              <button
                type="button"
                onClick={loadMetabaseStatus}
                disabled={refreshing}
                className="inline-flex items-center gap-2 px-4 py-2.5 rounded-xl text-xs font-semibold bg-[#38BDF8] text-slate-950 hover:opacity-90 transition disabled:opacity-60"
              >
                <RefreshCw className={`w-3.5 h-3.5 ${refreshing ? "animate-spin" : ""}`} />
                Check Dashboard Availability
              </button>
            )}

            <a
              href={homeUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1.5 px-4 py-2.5 rounded-xl text-xs font-semibold border border-[var(--border-subtle)] hover:bg-white/5 transition"
            >
              Open Metabase Administration
              <ExternalLink className="w-3.5 h-3.5" />
            </a>
          </div>
        </div>

        <div className="lg:col-span-4 space-y-2.5 text-xs">
          <div className="p-3.5 rounded-xl bg-white/5 border border-[var(--border-subtle)] flex items-center justify-between">
            <span className="flex items-center gap-2 font-semibold">
              <BarChart3 className="w-4 h-4 text-[#8B5CF6]" /> Dashboard Cards
            </span>
            <span className="font-extrabold">
              {status?.total_cards !== null && status?.total_cards !== undefined
                ? `${status.total_cards} / ${status.expected_cards ?? 27}`
                : "Unavailable"}
            </span>
          </div>
          <div className="p-3.5 rounded-xl bg-white/5 border border-[var(--border-subtle)] flex items-center justify-between">
            <span className="flex items-center gap-2 font-semibold">
              <RefreshCw className="w-4 h-4 text-emerald-400" /> Auto-Refresh
            </span>
            <span className="font-extrabold">
              {status?.refresh_seconds ? `${Math.max(1, Math.round(status.refresh_seconds / 60))} Minutes` : "Unavailable"}
            </span>
          </div>
          <div className="p-3.5 rounded-xl bg-white/5 border border-[var(--border-subtle)] flex items-center justify-between">
            <span className="flex items-center gap-2 font-semibold">
              <CheckCircle2 className="w-4 h-4 text-[#38BDF8]" /> Field Filters
            </span>
            <span className="font-extrabold">
              {status?.total_filters !== null && status?.total_filters !== undefined
                ? status.total_filters
                : "Unavailable"}
            </span>
          </div>
          <div className="p-3.5 rounded-xl bg-white/5 border border-[var(--border-subtle)] space-y-1">
            <div className="flex items-center justify-between">
              <span className="text-[var(--text-muted)]">Discovered Dashboard ID</span>
              <span className="font-bold">{status?.dashboard_id ?? "Not yet verified"}</span>
            </div>
            <div className="flex items-center justify-between">
              <span className="text-[var(--text-muted)]">Query Verification</span>
              <span className="font-bold">
                {status?.query_verified ? "Verified" : "Pending / Unverified"}
              </span>
            </div>
            <div className="flex items-center justify-between">
              <span className="text-[var(--text-muted)]">Last Checked</span>
              <span className="font-medium">{formatIstTimestamp(status?.checked_at)}</span>
            </div>
          </div>
        </div>
      </section>

      {!status?.embedding_available ? (
        <section className="glass-card p-6 space-y-2" data-testid="metabase-embed-fallback">
          <h3 className="font-bold text-sm flex items-center gap-2">
            <ShieldCheck className="w-4 h-4 text-[#38BDF8]" />
            Direct Tab Access (Cross-Origin Security Preserved)
          </h3>
          <p className="text-xs text-[var(--text-secondary)] leading-relaxed">
            Embedded viewing is unavailable in this environment because Metabase enforces{" "}
            <code>X-Frame-Options: DENY</code> and <code>Content-Security-Policy: frame-ancestors &apos;none&apos;</code>{" "}
            across browser origins. Open the full dashboard directly in a new tab to preserve Metabase authentication
            and 5-minute automatic refresh.
          </p>
          {isReady && status?.dashboard_url ? (
            <div className="pt-1">
              <a
                href={status.dashboard_url}
                target="_blank"
                rel="noopener noreferrer"
                className="inline-flex items-center gap-1.5 text-xs font-semibold text-[#38BDF8] hover:underline"
              >
                Open Full Dashboard ({status.dashboard_url})
                <ExternalLink className="w-3.5 h-3.5" />
              </a>
            </div>
          ) : null}
        </section>
      ) : null}

      {showSetupGuide ? (
        <section className="glass-card p-6 space-y-3" data-testid="metabase-setup-guide">
          <h3 className="font-bold text-sm flex items-center gap-2 text-amber-300">
            <Terminal className="w-4 h-4" />
            Local Dashboard Provisioning & Recovery Steps
          </h3>
          <p className="text-xs text-[var(--text-secondary)] leading-relaxed">
            If the dashboard has not been provisioned yet or PostgreSQL data is still empty, run these non-destructive
            commands from <code>weather-pipeline-simple/</code>:
          </p>
          <pre className="p-3.5 rounded-xl bg-black/40 border border-[var(--border-subtle)] text-[11px] overflow-x-auto text-slate-200 leading-relaxed">
{`# 1. Verify Airflow & Postgres data readiness
docker compose ps
# 2. Complete Metabase initial admin setup at ${homeUrl} (if first run)
# 3. Provision or restore the 27-card dashboard idempotently:
docker compose --profile provision run --rm metabase-provision`}
          </pre>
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
          <div className="font-bold text-sm text-emerald-400">Data Quality & KPI Section (4)</div>
          <p className="text-[var(--text-secondary)] leading-relaxed">
            Completeness trend by city, data quality status summary, API ingestion telemetry table, and pipeline KPI
            scorecard against targets.
          </p>
        </div>
      </section>
    </AppShell>
  );
}
