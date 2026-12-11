"use client";

import React, { useCallback, useEffect, useState } from "react";
import Link from "next/link";
import { MapPin, Sparkles } from "lucide-react";
import { AppShell } from "@/components/AppShell";
import { DynamicIndiaMap } from "@/components/DynamicMapWrapper";
import { EmptyNotice, ErrorState, LoadingGrid } from "@/components/KpiCard";
import { AqiGauge, RiskMeter } from "@/components/WeatherAnimations";
import { fetchApi, formatIstTimestamp, formatNumber, getAqiColor, getRiskColor } from "@/lib/api";
import type { CitySnapshot, Pm25Forecast } from "@/lib/types";

interface CitiesResponse {
  cities: CitySnapshot[];
}

interface CityDetailResponse {
  city: string;
  snapshot: CitySnapshot | null;
  pm25_forecast: Pm25Forecast | null;
}

export default function MapPage() {
  const [cities, setCities] = useState<CitySnapshot[]>([]);
  const [selectedCity, setSelectedCity] = useState<string>("Delhi");
  const [detail, setDetail] = useState<CityDetailResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const fetchCities = useCallback(() => {
    return fetchApi<CitiesResponse>("/api/v1/cities");
  }, []);

  const applyCities = (res: CitiesResponse) => {
    setCities(res.cities);
    setSelectedCity((prev) =>
      res.cities.length > 0 && !res.cities.some((c) => c.city === prev)
        ? res.cities[0].city
        : prev
    );
  };

  const loadCities = async () => {
    try {
      setLoading(true);
      setError(null);
      const res = await fetchCities();
      applyCities(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load city map markers");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    let cancelled = false;
    fetchCities()
      .then((res) => {
        if (cancelled) return;
        applyCities(res);
        setError(null);
      })
      .catch((err) => {
        if (cancelled) return;
        setError(err instanceof Error ? err.message : "Failed to load city map markers");
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [fetchCities]);

  useEffect(() => {
    if (!selectedCity) return;
    fetchApi<CityDetailResponse>(`/api/v1/cities/${encodeURIComponent(selectedCity)}`)
      .then(setDetail)
      .catch(() => setDetail(null));
  }, [selectedCity]);

  const active = cities.find((c) => c.city === selectedCity) || detail?.snapshot || null;

  return (
    <AppShell
      title="Interactive India Environmental Map"
      subtitle="Color-coded US AQI pin badges across 8 monitored Indian metropolitan stations"
    >
      {error ? <ErrorState message={error} onRetry={loadCities} /> : null}
      {loading ? <LoadingGrid cards={4} /> : null}
      {!loading && !error && cities.length === 0 ? (
        <EmptyNotice message="No city coordinates or risk markers loaded yet. Trigger weather_master_pipeline_dag to populate PostgreSQL tables." />
      ) : null}

      {!loading && cities.length > 0 ? (
        <section className="grid grid-cols-1 xl:grid-cols-12 gap-6">
          <div className="xl:col-span-8 glass-card p-4 space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2 px-1">
              <div className="flex items-center gap-2 text-xs font-semibold">
                <MapPin className="w-4 h-4 text-[#8B5CF6]" />
                Click any city pin to inspect telemetry & forecast
              </div>
              <div className="flex items-center gap-2 text-[11px] text-[var(--text-muted)]">
                <span className="inline-flex items-center gap-1">
                  <span className="w-2.5 h-2.5 rounded-sm bg-[#22C55E]" /> Good (≤50)
                </span>
                <span className="inline-flex items-center gap-1">
                  <span className="w-2.5 h-2.5 rounded-sm bg-[#F59E0B]" /> Moderate
                </span>
                <span className="inline-flex items-center gap-1">
                  <span className="w-2.5 h-2.5 rounded-sm bg-[#F97316]" /> Sensitive
                </span>
                <span className="inline-flex items-center gap-1">
                  <span className="w-2.5 h-2.5 rounded-sm bg-[#EF4444]" /> Unhealthy+
                </span>
              </div>
            </div>

            <DynamicIndiaMap
              cities={cities}
              selectedCity={selectedCity}
              onSelectCity={(city) => setSelectedCity(city)}
              height="520px"
            />
          </div>

          <div className="xl:col-span-4 space-y-4">
            {active ? (
              <div className="glass-card p-6 space-y-5">
                <div className="flex items-center justify-between">
                  <div>
                    <div className="text-xs uppercase tracking-wider text-[var(--text-muted)]">
                      Selected Station
                    </div>
                    <h2 className="text-2xl font-extrabold">{active.city}</h2>
                  </div>
                  <span
                    className="text-xs font-bold px-3 py-1 rounded-full"
                    style={{
                      color: getRiskColor(active.risk_category),
                      backgroundColor: `${getRiskColor(active.risk_category)}20`,
                    }}
                  >
                    {active.risk_category} Risk
                  </span>
                </div>

                <AqiGauge aqi={active.live_us_aqi ?? active.aqi_max} city={active.city} />

                <RiskMeter
                  score={active.risk_score}
                  category={active.risk_category}
                  confidence={active.score_confidence}
                />

                <div className="grid grid-cols-2 gap-3 text-xs">
                  <div className="p-3 rounded-xl bg-white/5 border border-[var(--border-subtle)]">
                    <div className="text-[var(--text-muted)]">Temperature</div>
                    <div className="text-base font-bold mt-0.5">
                      {formatNumber(active.live_temp_c ?? active.temp_mean, 1, "°C")}
                    </div>
                  </div>
                  <div className="p-3 rounded-xl bg-white/5 border border-[var(--border-subtle)]">
                    <div className="text-[var(--text-muted)]">Humidity</div>
                    <div className="text-base font-bold mt-0.5">
                      {formatNumber(active.live_humidity_pct ?? active.humidity_mean, 0, "%")}
                    </div>
                  </div>
                  <div className="p-3 rounded-xl bg-white/5 border border-[var(--border-subtle)]">
                    <div className="text-[var(--text-muted)]">PM2.5</div>
                    <div className="text-base font-bold mt-0.5">
                      {formatNumber(active.live_pm25 ?? active.pm25_mean, 1, " µg/m³")}
                    </div>
                  </div>
                  <div className="p-3 rounded-xl bg-white/5 border border-[var(--border-subtle)]">
                    <div className="text-[var(--text-muted)]">Wind Speed</div>
                    <div className="text-base font-bold mt-0.5">
                      {formatNumber(active.live_wind_kmh ?? active.wind_max_kmh, 1, " km/h")}
                    </div>
                  </div>
                </div>

                {detail?.pm25_forecast ? (
                  <div className="p-3.5 rounded-xl bg-[#8B5CF6]/10 border border-[#8B5CF6]/30 text-xs space-y-1">
                    <div className="flex items-center justify-between font-bold text-violet-300">
                      <span className="inline-flex items-center gap-1.5">
                        <Sparkles className="w-3.5 h-3.5" /> Next-Day PM2.5 Forecast
                      </span>
                      <span>{detail.pm25_forecast.forecast_date}</span>
                    </div>
                    <div className="text-sm font-extrabold">
                      {detail.pm25_forecast.predicted_pm25.toFixed(1)} µg/m³{" "}
                      <span className="font-normal text-[var(--text-secondary)]">
                        ({detail.pm25_forecast.model_name})
                      </span>
                    </div>
                  </div>
                ) : null}

                <div className="text-[11px] text-[var(--text-muted)] flex items-center justify-between pt-2 border-t border-[var(--border-subtle)]">
                  <span>Live: {formatIstTimestamp(active.live_observed_at)}</span>
                  <Link href="/compare" className="text-[#38BDF8] hover:underline">
                    Compare cities →
                  </Link>
                </div>
              </div>
            ) : null}

            <div className="glass-card p-4 space-y-2">
              <div className="text-xs font-bold uppercase tracking-wider text-[var(--text-muted)]">
                Quick Station Switcher
              </div>
              <div className="grid grid-cols-2 gap-2">
                {cities.map((c) => (
                  <button
                    key={c.city}
                    type="button"
                    onClick={() => setSelectedCity(c.city)}
                    className={`px-3 py-2 rounded-xl text-xs font-semibold flex items-center justify-between border transition ${
                      selectedCity === c.city
                        ? "border-[#8B5CF6] bg-[#8B5CF6]/15"
                        : "border-[var(--border-subtle)] hover:bg-white/5"
                    }`}
                  >
                    <span>{c.city}</span>
                    <span style={{ color: getAqiColor(c.live_us_aqi ?? c.aqi_max) }}>
                      {c.live_us_aqi ?? c.aqi_max ?? "—"}
                    </span>
                  </button>
                ))}
              </div>
            </div>
          </div>
        </section>
      ) : null}
    </AppShell>
  );
}
