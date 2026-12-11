"use client";

import React, { useEffect, useState } from "react";
import { motion, useReducedMotion } from "framer-motion";
import { getAqiColor, getAqiLabel, getRiskColor } from "@/lib/api";

export type WeatherCondition = "sunny" | "cloudy" | "rain" | "storm" | "windy" | "haze";

export function inferWeatherCondition({
  rainMm,
  windKmh,
  cloudCoverPct,
  aqi,
}: {
  rainMm?: number | null;
  windKmh?: number | null;
  cloudCoverPct?: number | null;
  aqi?: number | null;
}): WeatherCondition {
  if ((rainMm ?? 0) >= 8 && (windKmh ?? 0) >= 28) return "storm";
  if ((rainMm ?? 0) > 0.2) return "rain";
  if ((windKmh ?? 0) >= 24) return "windy";
  if ((aqi ?? 0) >= 151) return "haze";
  if ((cloudCoverPct ?? 0) >= 55) return "cloudy";
  return "sunny";
}

export function AnimatedWeatherIcon({
  condition,
  size = 56,
}: {
  condition: WeatherCondition;
  size?: number;
}) {
  const reduceMotion = useReducedMotion();

  if (condition === "sunny") {
    return (
      <svg width={size} height={size} viewBox="0 0 64 64" fill="none" aria-label="Clear sunshine">
        <defs>
          <radialGradient id="sunCoreGrad" cx="50%" cy="50%" r="50%">
            <stop offset="0%" stopColor="#FDE047" />
            <stop offset="100%" stopColor="#F59E0B" />
          </radialGradient>
        </defs>
        <motion.g
          animate={reduceMotion ? undefined : { rotate: 360 }}
          transition={{ duration: 24, repeat: Infinity, ease: "linear" }}
          style={{ transformOrigin: "32px 32px" }}
        >
          {[0, 45, 90, 135, 180, 225, 270, 315].map((angle) => (
            <line
              key={angle}
              x1="32"
              y1="6"
              x2="32"
              y2="13"
              stroke="#FBBF24"
              strokeWidth="3"
              strokeLinecap="round"
              transform={`rotate(${angle} 32 32)`}
            />
          ))}
        </motion.g>
        <motion.circle
          cx="32"
          cy="32"
          r="14"
          fill="url(#sunCoreGrad)"
          animate={reduceMotion ? undefined : { scale: [1, 1.06, 1] }}
          transition={{ duration: 3.5, repeat: Infinity, ease: "easeInOut" }}
        />
      </svg>
    );
  }

  if (condition === "rain" || condition === "storm") {
    const isStorm = condition === "storm";
    return (
      <svg width={size} height={size} viewBox="0 0 64 64" fill="none" aria-label={isStorm ? "Storm" : "Rain"}>
        <motion.g
          animate={reduceMotion ? undefined : { x: [-1.5, 1.5, -1.5] }}
          transition={{ duration: 4, repeat: Infinity, ease: "easeInOut" }}
        >
          <path
            d="M20 38h26a9 9 0 0 0 1.4-17.9A12 12 0 0 0 24.4 17a10 10 0 0 0-4.4 21Z"
            fill={isStorm ? "#64748B" : "#94A3B8"}
          />
        </motion.g>
        {isStorm ? (
          <motion.polygon
            points="33,37 27,48 33,48 30,58 41,45 35,45"
            fill="#FACC15"
            animate={reduceMotion ? undefined : { opacity: [0.35, 1, 0.2, 1] }}
            transition={{ duration: 1.8, repeat: Infinity, ease: "easeInOut" }}
          />
        ) : null}
        {[22, 32, 42].map((x, idx) => (
          <motion.line
            key={x}
            x1={x}
            y1="42"
            x2={x - 3}
            y2="52"
            stroke="#38BDF8"
            strokeWidth="2.8"
            strokeLinecap="round"
            animate={reduceMotion ? undefined : { y: [0, 6, 0], opacity: [0.95, 0.25, 0.95] }}
            transition={{ duration: 1.1, delay: idx * 0.25, repeat: Infinity }}
          />
        ))}
      </svg>
    );
  }

  if (condition === "windy") {
    return (
      <svg width={size} height={size} viewBox="0 0 64 64" fill="none" aria-label="Windy">
        {[22, 32, 42].map((y, idx) => (
          <motion.path
            key={y}
            d={`M10 ${y} Q26 ${y - 4} 42 ${y} T54 ${y - 3}`}
            stroke={idx === 1 ? "#8B5CF6" : "#38BDF8"}
            strokeWidth="3"
            strokeLinecap="round"
            fill="none"
            animate={reduceMotion ? undefined : { x: [-3, 3, -3], opacity: [0.6, 1, 0.6] }}
            transition={{ duration: 2.2, delay: idx * 0.2, repeat: Infinity }}
          />
        ))}
      </svg>
    );
  }

  if (condition === "haze") {
    return (
      <svg width={size} height={size} viewBox="0 0 64 64" fill="none" aria-label="Air quality haze">
        <circle cx="32" cy="24" r="10" fill="#F97316" fillOpacity="0.85" />
        {[34, 42, 50].map((y, idx) => (
          <motion.line
            key={y}
            x1="12"
            y1={y}
            x2="52"
            y2={y}
            stroke={idx === 0 ? "#FDBA74" : "#94A3B8"}
            strokeWidth="3"
            strokeLinecap="round"
            animate={reduceMotion ? undefined : { x: [idx % 2 === 0 ? -3 : 3, idx % 2 === 0 ? 3 : -3, idx % 2 === 0 ? -3 : 3] }}
            transition={{ duration: 3.4, repeat: Infinity }}
          />
        ))}
      </svg>
    );
  }

  // cloudy
  return (
    <svg width={size} height={size} viewBox="0 0 64 64" fill="none" aria-label="Partly cloudy">
      <circle cx="24" cy="24" r="9" fill="#FBBF24" />
      <motion.path
        d="M21 44h25a8.5 8.5 0 0 0 1.2-16.9A11.5 11.5 0 0 0 24.8 24a9.5 9.5 0 0 0-3.8 20Z"
        fill="#CBD5E1"
        animate={reduceMotion ? undefined : { x: [-2, 2, -2] }}
        transition={{ duration: 5, repeat: Infinity, ease: "easeInOut" }}
      />
    </svg>
  );
}

export function AnimatedCounter({
  value,
  decimals = 1,
  suffix = "",
  fallback = "Unavailable",
}: {
  value: number | null | undefined;
  decimals?: number;
  suffix?: string;
  fallback?: string;
}) {
  const reduceMotion = useReducedMotion();
  const [display, setDisplay] = useState<number>(value ?? 0);

  useEffect(() => {
    if (value === null || value === undefined || Number.isNaN(value) || reduceMotion) return;
    const start = 0;
    const duration = 550;
    const startTime = performance.now();
    let frame = 0;

    const tick = (now: number) => {
      const progress = Math.min(1, (now - startTime) / duration);
      const eased = 1 - Math.pow(1 - progress, 3);
      setDisplay(start + (value - start) * eased);
      if (progress < 1) {
        frame = requestAnimationFrame(tick);
      }
    };
    frame = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(frame);
  }, [value, reduceMotion]);

  if (value === null || value === undefined || Number.isNaN(value)) {
    return <span className="text-[var(--text-muted)] text-sm font-medium">{fallback}</span>;
  }
  const renderedValue = reduceMotion ? value : display;
  return (
    <span>
      {renderedValue.toFixed(decimals)}
      {suffix}
    </span>
  );
}

export function RadialMetricRing({
  label,
  value,
  max = 100,
  unit = "%",
  badgeText,
  accent = "#8B5CF6",
}: {
  label: string;
  value: number | null | undefined;
  max?: number;
  unit?: string;
  badgeText?: string;
  accent?: string;
}) {
  const radius = 32;
  const circumference = 2 * Math.PI * radius;
  const safeVal = value !== null && value !== undefined && !Number.isNaN(value) ? Math.max(0, Math.min(max, value)) : null;
  const pct = safeVal !== null ? safeVal / max : 0;
  const dashOffset = circumference * (1 - pct);

  return (
    <div className="glass-card p-4 flex flex-col justify-between min-h-[144px]">
      <div className="flex items-center justify-between gap-2">
        <span className="text-xs font-medium text-[var(--text-secondary)]">{label}</span>
        {badgeText ? (
          <span className="text-[11px] font-semibold px-2 py-0.5 rounded-full bg-white/5 text-[var(--text-secondary)]">
            {badgeText}
          </span>
        ) : null}
      </div>
      <div className="flex items-center justify-center my-2 relative">
        <svg width="84" height="84" viewBox="0 0 84 84" className="-rotate-90">
          <circle
            cx="42"
            cy="42"
            r={radius}
            fill="none"
            stroke="var(--ring-track)"
            strokeWidth="7"
          />
          <motion.circle
            cx="42"
            cy="42"
            r={radius}
            fill="none"
            stroke={safeVal === null ? "#64748B" : accent}
            strokeWidth="7"
            strokeLinecap="round"
            strokeDasharray={circumference}
            initial={{ strokeDashoffset: circumference }}
            animate={{ strokeDashoffset: dashOffset }}
            transition={{ duration: 0.7, ease: "easeOut" }}
          />
        </svg>
        <span className="absolute text-sm font-bold text-[var(--text-primary)]">
          {safeVal !== null ? `${Math.round(safeVal)}${unit}` : "N/A"}
        </span>
      </div>
    </div>
  );
}

export function AqiGauge({
  aqi,
  city,
  sublabel = "US AQI",
}: {
  aqi: number | null | undefined;
  city: string;
  sublabel?: string;
}) {
  const color = getAqiColor(aqi);
  const label = getAqiLabel(aqi);
  const capped = aqi !== null && aqi !== undefined ? Math.max(0, Math.min(350, aqi)) : 0;
  const pct = capped / 350;
  const arcLen = 220;

  return (
    <div className="flex flex-col items-center justify-center">
      <div className="relative w-[190px] h-[116px] flex items-end justify-center">
        <svg viewBox="0 0 200 115" className="w-full h-full overflow-visible">
          <path
            d="M 25 100 A 75 75 0 0 1 175 100"
            fill="none"
            stroke="var(--ring-track)"
            strokeWidth="12"
            strokeLinecap="round"
          />
          <motion.path
            d="M 25 100 A 75 75 0 0 1 175 100"
            fill="none"
            stroke={color}
            strokeWidth="12"
            strokeLinecap="round"
            strokeDasharray={arcLen}
            initial={{ strokeDashoffset: arcLen }}
            animate={{ strokeDashoffset: arcLen * (1 - pct) }}
            transition={{ duration: 0.75, ease: "easeOut" }}
          />
        </svg>
        <div className="absolute bottom-2 text-center">
          <div className="text-3xl font-extrabold tracking-tight" style={{ color }}>
            {aqi !== null && aqi !== undefined ? Math.round(aqi) : "N/A"}
          </div>
          <div className="text-[11px] uppercase tracking-wider text-[var(--text-muted)]">
            {sublabel} · {city}
          </div>
        </div>
      </div>
      <span
        className="mt-2 inline-flex items-center px-3 py-1 rounded-full text-xs font-semibold border"
        style={{
          color,
          borderColor: `${color}55`,
          backgroundColor: `${color}1A`,
        }}
      >
        {label}
      </span>
    </div>
  );
}

export function RiskMeter({
  score,
  category,
  confidence,
}: {
  score: number | null | undefined;
  category: string;
  confidence?: string;
}) {
  const color = getRiskColor(category);
  const safeScore = score !== null && score !== undefined ? Math.max(0, Math.min(9, score)) : null;

  return (
    <div className="space-y-2.5">
      <div className="flex items-baseline justify-between">
        <div className="flex items-baseline gap-2">
          <span className="text-3xl font-extrabold" style={{ color }}>
            {safeScore !== null ? safeScore : "—"}
          </span>
          <span className="text-xs text-[var(--text-muted)]">/ 9 Educational Risk Index</span>
        </div>
        <span
          className="text-xs font-semibold px-2.5 py-0.5 rounded-full"
          style={{ color, backgroundColor: `${color}22` }}
        >
          {category}
        </span>
      </div>
      <div className="grid grid-cols-9 gap-1.5">
        {Array.from({ length: 9 }, (_, i) => {
          const active = safeScore !== null && i < safeScore;
          return (
            <motion.div
              key={i}
              initial={{ scaleY: 0.5, opacity: 0.3 }}
              animate={{ scaleY: 1, opacity: 1 }}
              transition={{ duration: 0.3, delay: i * 0.03 }}
              className="h-2.5 rounded-full"
              style={{
                backgroundColor: active ? color : "var(--ring-track)",
              }}
            />
          );
        })}
      </div>
      {confidence ? (
        <div className="text-xs text-[var(--text-muted)] flex justify-between">
          <span>Confidence: {confidence}</span>
          <span>0-2 Low · 3-4 Mod · 5-6 High · 7-9 Severe</span>
        </div>
      ) : null}
    </div>
  );
}
