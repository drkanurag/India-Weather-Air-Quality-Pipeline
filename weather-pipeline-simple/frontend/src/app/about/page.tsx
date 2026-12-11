"use client";

import React from "react";
import { Database, Layers, ShieldCheck, Wind } from "lucide-react";
import { AppShell } from "@/components/AppShell";

export default function AboutPage() {
  return (
    <AppShell
      title="About the Platform & Methodology"
      subtitle="Architecture, Open-Meteo data attribution, risk index rubric, and transparent limitations"
    >
      <section className="glass-card p-6 space-y-4">
        <h2 className="text-xl font-bold flex items-center gap-2">
          <Layers className="w-5 h-5 text-[#8B5CF6]" />
          System Architecture
        </h2>
        <p className="text-sm text-[var(--text-secondary)] leading-relaxed">
          <strong>India Weather and Air Quality Intelligence Pipeline</strong> orchestrates daily batch analytics (90-day
          historical lookback, 17 hourly environmental variables) alongside a 15-minute live micro-batch polling pipeline
          across 8 Indian metropolitan cities: Delhi, Mumbai, Bengaluru, Chennai, Kolkata, Hyderabad, Pune, and Ahmedabad.
        </p>
        <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-3 text-xs pt-2">
          <div className="p-4 rounded-xl border border-[var(--border-subtle)] bg-white/5">
            <div className="font-bold text-[#38BDF8] mb-1">1. Open-Meteo APIs</div>
            <p className="text-[var(--text-secondary)]">
              Forecast & Air Quality endpoints queried with exponential backoff retries, batch coordinates, and HTTP
              status telemetry.
            </p>
          </div>
          <div className="p-4 rounded-xl border border-[var(--border-subtle)] bg-white/5">
            <div className="font-bold text-[#8B5CF6] mb-1">2. Apache Airflow 2.9.2</div>
            <p className="text-[var(--text-secondary)]">
              7 modular DAGs including sequential Master orchestration, Data Quality gating, Feature Engineering, Risk
              Scoring, ML Forecasting, and 15-min Live sync.
            </p>
          </div>
          <div className="p-4 rounded-xl border border-[var(--border-subtle)] bg-white/5">
            <div className="font-bold text-emerald-400 mb-1">3. PostgreSQL 15 + 13 CSVs</div>
            <p className="text-[var(--text-secondary)]">
              Transactional staging swaps & idempotent UPSERTs paired with 13 validated, date-stamped CSV exports under{" "}
              <code>data/</code>.
            </p>
          </div>
          <div className="p-4 rounded-xl border border-[var(--border-subtle)] bg-white/5">
            <div className="font-bold text-amber-400 mb-1">4. FastAPI + Next.js + Metabase</div>
            <p className="text-[var(--text-secondary)]">
              Read-only <code>metabase_ro</code> role powers both the 27-card Metabase workspace and this FastAPI +
              Next.js intelligence platform.
            </p>
          </div>
        </div>
      </section>

      <section className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <div className="glass-card p-6 space-y-3">
          <h3 className="text-base font-bold flex items-center gap-2">
            <Wind className="w-4 h-4 text-[#38BDF8]" />
            US AQI vs India National AQI
          </h3>
          <p className="text-xs text-[var(--text-secondary)] leading-relaxed">
            Open-Meteo publishes Air Quality Index using the <strong>United States EPA AQI (US AQI)</strong> methodology
            across breakpoints (0–50 Good, 51–100 Moderate, 101–150 Unhealthy for Sensitive Groups, 151–200 Unhealthy,
            201–300 Very Unhealthy, &gt;300 Hazardous). This differs numerically from India&apos;s Central Pollution Control
            Board (CPCB) National AQI scale and should not be equated directly without re-computing Indian breakpoints.
          </p>
        </div>

        <div className="glass-card p-6 space-y-3">
          <h3 className="text-base font-bold flex items-center gap-2">
            <ShieldCheck className="w-4 h-4 text-amber-400" />
            Educational Risk Rubric & Limitations
          </h3>
          <ul className="text-xs text-[var(--text-secondary)] space-y-1.5 list-disc pl-4 leading-relaxed">
            <li>
              <strong>Model-Based Gridded Telemetry:</strong> Open-Meteo combines NWP atmospheric and chemical transport
              models rather than physical CPCB/IMD ground sensor probes.
            </li>
            <li>
              <strong>Micro-Batch vs Streaming:</strong> Open-Meteo exposes 15-minute polled snapshots; the live DAG is
              explicitly micro-batch polling rather than event-driven Kafka streaming.
            </li>
            <li>
              <strong>Educational Scoring:</strong> The 0–9 composite score (AQI 0–4, Heat 0–2, PM2.5 trend 0–1, Rain
              0–1, Humidity 0–1) is a deterministic academic indicator and excludes incomplete observations via a gated{" "}
              <code>Insufficient Data</code> status.
            </li>
          </ul>
        </div>
      </section>

      <section className="glass-card p-6 space-y-2 text-xs">
        <div className="font-bold text-sm flex items-center gap-2">
          <Database className="w-4 h-4 text-emerald-400" />
          Open-Meteo Attribution & Licensing
        </div>
        <p className="text-[var(--text-secondary)] leading-relaxed">
          Weather and air quality data provided by{" "}
          <a
            href="https://open-meteo.com/"
            target="_blank"
            rel="noopener noreferrer"
            className="text-[#38BDF8] underline"
          >
            Open-Meteo.com
          </a>{" "}
          under CC BY 4.0 for non-commercial open data usage. Model outputs include Copernicus CAMS atmospheric composition
          and ECMWF/GFS/ICON weather guidance.
        </p>
      </section>
    </AppShell>
  );
}
