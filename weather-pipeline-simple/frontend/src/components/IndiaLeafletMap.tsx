"use client";

import React, { useEffect, useRef } from "react";
import L from "leaflet";
import "leaflet/dist/leaflet.css";
import { getAqiColor, getRiskColor, formatNumber } from "@/lib/api";
import { CitySnapshot } from "@/lib/types";
import { useTheme } from "./ThemeProvider";

export default function IndiaLeafletMap({
  cities,
  selectedCity,
  onSelectCity,
  height = "460px",
}: {
  cities: CitySnapshot[];
  selectedCity: string | null;
  onSelectCity: (city: string) => void;
  height?: string;
}) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const mapRef = useRef<L.Map | null>(null);
  const tileLayerRef = useRef<L.TileLayer | null>(null);
  const markersLayerRef = useRef<L.LayerGroup | null>(null);
  const { theme } = useTheme();

  useEffect(() => {
    if (!containerRef.current || mapRef.current) return;

    const map = L.map(containerRef.current, {
      center: [21.15, 79.08],
      zoom: 5,
      zoomControl: true,
      scrollWheelZoom: true,
    });
    mapRef.current = map;
    markersLayerRef.current = L.layerGroup().addTo(map);

    return () => {
      map.remove();
      mapRef.current = null;
      tileLayerRef.current = null;
      markersLayerRef.current = null;
    };
  }, []);

  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;

    if (tileLayerRef.current) {
      map.removeLayer(tileLayerRef.current);
    }
    const url = "https://tile.openstreetmap.org/{z}/{x}/{y}.png";

    const layer = L.tileLayer(url, {
      attribution: '&copy; OpenStreetMap contributors',
      maxZoom: 18,
    });
    layer.addTo(map);
    tileLayerRef.current = layer;
  }, [theme]);

  useEffect(() => {
    const map = mapRef.current;
    const markers = markersLayerRef.current;
    if (!map || !markers) return;
    markers.clearLayers();

    cities.forEach((cityRow) => {
      if (cityRow.latitude === null || cityRow.longitude === null) return;
      const liveOrDailyAqi = cityRow.live_us_aqi ?? cityRow.aqi_max;
      const aqiColor = getAqiColor(liveOrDailyAqi);
      const riskColor = getRiskColor(cityRow.risk_category);
      const isSelected = selectedCity === cityRow.city;

      const iconHtml = `
        <div style="
          display:flex;
          flex-direction:column;
          align-items:center;
          transform:translate(-50%, -50%);
          cursor:pointer;
        ">
          <div style="
            min-width:44px;
            padding:4px 9px;
            border-radius:10px;
            background:${aqiColor};
            color:#ffffff;
            font-weight:800;
            font-size:12px;
            text-align:center;
            border:2px solid ${isSelected ? "#ffffff" : "rgba(15,23,42,0.85)"};
            box-shadow:${isSelected ? "0 0 0 5px rgba(139,92,246,0.45), 0 8px 18px rgba(0,0,0,0.45)" : "0 4px 12px rgba(0,0,0,0.35)"};
          ">
            ${liveOrDailyAqi !== null && liveOrDailyAqi !== undefined ? Math.round(liveOrDailyAqi) : "N/A"}
          </div>
          <div style="
            margin-top:3px;
            padding:1px 6px;
            border-radius:6px;
            background:rgba(10,12,22,0.85);
            color:#f8fafc;
            font-size:10px;
            font-weight:600;
            white-space:nowrap;
            border:1px solid ${riskColor}88;
          ">
            ${cityRow.city}
          </div>
        </div>
      `;

      const marker = L.marker([cityRow.latitude, cityRow.longitude], {
        icon: L.divIcon({
          className: "custom-aqi-pin",
          html: iconHtml,
          iconSize: [0, 0],
        }),
      });

      marker.on("click", () => {
        onSelectCity(cityRow.city);
      });

      marker.bindTooltip(
        `<div style="font-family:Inter,sans-serif;font-size:12px;line-height:1.45;">
          <strong>${cityRow.city}</strong><br/>
          US AQI: <strong>${liveOrDailyAqi ?? "Unavailable"}</strong> (${cityRow.aqi_category ?? "N/A"})<br/>
          Temp: ${formatNumber(cityRow.live_temp_c ?? cityRow.temp_mean, 1, "°C")}<br/>
          Risk: ${cityRow.risk_score ?? "N/A"}/9 (${cityRow.risk_category})
        </div>`,
        { direction: "top", offset: [0, -14] }
      );

      marker.addTo(markers);
    });
  }, [cities, selectedCity, onSelectCity]);

  return (
    <div
      ref={containerRef}
      style={{ height }}
      className="w-full rounded-2xl overflow-hidden border border-[var(--border-subtle)] bg-[#0f1323] z-10"
      aria-label="Interactive India monitoring stations map"
    />
  );
}
