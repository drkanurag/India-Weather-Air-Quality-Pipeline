"use client";

import React from "react";

export function KpiCard({
  title,
  value,
  subtitle,
  icon,
  accent = "#8B5CF6",
  badge,
  badgeColor,
}: {
  title: string;
  value: React.ReactNode;
  subtitle?: string;
  icon?: React.ReactNode;
  accent?: string;
  badge?: string;
  badgeColor?: string;
}) {
  return (
    <div className="glass-card p-5 flex flex-col justify-between gap-3 transition-transform duration-200 hover:-translate-y-0.5">
      <div className="flex items-start justify-between gap-2">
        <span className="text-xs font-medium uppercase tracking-wider text-[var(--text-muted)]">
          {title}
        </span>
        {icon ? (
          <div
            className="p-2 rounded-xl border border-[var(--border-subtle)]"
            style={{ backgroundColor: `${accent}1A`, color: accent }}
          >
            {icon}
          </div>
        ) : null}
      </div>
      <div className="text-2xl font-bold tracking-tight text-[var(--text-primary)]">{value}</div>
      {(subtitle || badge) && (
        <div className="flex items-center justify-between gap-2 text-xs">
          <span className="text-[var(--text-secondary)] truncate">{subtitle}</span>
          {badge ? (
            <span
              className="px-2 py-0.5 rounded-full font-semibold shrink-0"
              style={{
                color: badgeColor || accent,
                backgroundColor: `${badgeColor || accent}20`,
              }}
            >
              {badge}
            </span>
          ) : null}
        </div>
      )}
    </div>
  );
}

export function LoadingGrid({ cards = 4 }: { cards?: number }) {
  return (
    <div className="space-y-6 animate-pulse">
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-4">
        {Array.from({ length: cards }).map((_, idx) => (
          <div key={idx} className="glass-card p-5 h-32 flex flex-col justify-between">
            <div className="h-3 w-24 rounded bg-slate-500/20" />
            <div className="h-8 w-32 rounded bg-slate-500/25" />
            <div className="h-3 w-40 rounded bg-slate-500/15" />
          </div>
        ))}
      </div>
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <div className="glass-card h-80 bg-slate-500/10" />
        <div className="glass-card h-80 bg-slate-500/10" />
      </div>
    </div>
  );
}

export function ErrorState({
  title = "Unable to load environmental telemetry",
  message,
  onRetry,
}: {
  title?: string;
  message: string;
  onRetry?: () => void;
}) {
  return (
    <div className="glass-card p-6 border-red-500/30 bg-red-500/5">
      <h3 className="text-base font-semibold text-red-400">{title}</h3>
      <p className="text-sm text-[var(--text-secondary)] mt-1">{message}</p>
      {onRetry ? (
        <button
          type="button"
          onClick={onRetry}
          className="mt-4 px-4 py-2 rounded-xl text-xs font-semibold bg-red-500/20 text-red-300 hover:bg-red-500/30 transition"
        >
          Retry request
        </button>
      ) : null}
    </div>
  );
}

export function EmptyNotice({ message }: { message: string }) {
  return (
    <div className="glass-card p-6 text-center text-sm text-[var(--text-secondary)]">
      {message}
    </div>
  );
}
