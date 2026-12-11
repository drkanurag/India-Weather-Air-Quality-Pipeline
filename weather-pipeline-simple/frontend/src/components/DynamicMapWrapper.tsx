"use client";

import dynamic from "next/dynamic";
import type { CitySnapshot } from "@/lib/types";

const IndiaLeafletMap = dynamic(() => import("./IndiaLeafletMap"), {
  ssr: false,
  loading: () => (
    <div className="w-full h-[460px] rounded-2xl border border-[var(--border-subtle)] bg-slate-900/50 animate-pulse flex items-center justify-center text-xs text-[var(--text-muted)]">
      Loading interactive India station map...
    </div>
  ),
});

export function DynamicIndiaMap(props: {
  cities: CitySnapshot[];
  selectedCity: string | null;
  onSelectCity: (city: string) => void;
  height?: string;
}) {
  return <IndiaLeafletMap {...props} />;
}
