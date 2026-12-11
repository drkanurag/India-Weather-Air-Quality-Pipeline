"use client";

import React, { useState } from "react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { AnimatePresence, motion, useReducedMotion } from "framer-motion";
import {
  Activity,
  BarChart3,
  CloudSun,
  GitBranch,
  History,
  Home,
  Info,
  LayoutDashboard,
  MapPin,
  Menu,
  Moon,
  ShieldAlert,
  Sparkles,
  Sun,
  Wind,
  X,
  Database,
  Scale,
} from "lucide-react";
import { useTheme } from "./ThemeProvider";

interface NavItem {
  href: string;
  label: string;
  icon: React.ComponentType<{ className?: string }>;
}

const NAV_ITEMS: NavItem[] = [
  { href: "/", label: "Home", icon: Home },
  { href: "/overview", label: "Overview", icon: LayoutDashboard },
  { href: "/live-weather", label: "Live Weather", icon: CloudSun },
  { href: "/air-quality", label: "Air Quality", icon: Wind },
  { href: "/map", label: "India Map", icon: MapPin },
  { href: "/compare", label: "City Compare", icon: Scale },
  { href: "/history", label: "History", icon: History },
  { href: "/risk", label: "Risk Analysis", icon: ShieldAlert },
  { href: "/forecasts", label: "ML & Forecasts", icon: Sparkles },
  { href: "/quality", label: "Data Quality & KPIs", icon: Activity },
  { href: "/pipeline", label: "Airflow Pipeline", icon: GitBranch },
  { href: "/metabase", label: "Metabase Hub", icon: BarChart3 },
  { href: "/about", label: "About", icon: Info },
];

interface NavLinksProps {
  pathname: string;
  onNavigate?: () => void;
}

function NavLinks({ pathname, onNavigate }: NavLinksProps) {
  return (
    <nav aria-label="Primary navigation" className="space-y-1">
      {NAV_ITEMS.map((item) => {
        const Icon = item.icon;
        const active = pathname === item.href;
        return (
          <Link
            key={item.href}
            href={item.href}
            onClick={onNavigate}
            className={`group relative flex items-center gap-3 px-3.5 py-2.5 rounded-xl text-sm font-medium transition-colors ${
              active
                ? "text-white bg-gradient-to-r from-[#8B5CF6] to-[#6366F1] shadow-lg shadow-violet-500/20"
                : "text-[var(--text-secondary)] hover:text-[var(--text-primary)] hover:bg-white/5"
            }`}
          >
            <Icon className="w-4 h-4 shrink-0" />
            <span className="truncate">{item.label}</span>
          </Link>
        );
      })}
    </nav>
  );
}

export function AppShell({
  title,
  subtitle,
  children,
  headerRight,
}: {
  title: string;
  subtitle?: string;
  children: React.ReactNode;
  headerRight?: React.ReactNode;
}) {
  const pathname = usePathname();
  const { theme, toggleTheme } = useTheme();
  const [mobileOpen, setMobileOpen] = useState(false);
  const reduceMotion = useReducedMotion();

  return (
    <div className="min-h-screen flex bg-[var(--bg-canvas)] text-[var(--text-primary)]">
      {/* Desktop Sidebar */}
      <aside className="hidden lg:flex w-64 shrink-0 flex-col border-r border-[var(--border-subtle)] bg-[var(--bg-sidebar)] p-4 sticky top-0 h-screen overflow-y-auto">
        <Link href="/" className="flex items-center gap-3 px-2 py-2 mb-6">
          <div className="w-9 h-9 rounded-xl bg-gradient-to-br from-[#8B5CF6] to-[#38BDF8] flex items-center justify-center text-white shadow-md">
            <Database className="w-5 h-5" />
          </div>
          <div>
            <div className="text-sm font-bold tracking-tight">AeroPulse India</div>
            <div className="text-[11px] text-[var(--text-muted)]">Environmental Intelligence</div>
          </div>
        </Link>

        <NavLinks pathname={pathname} />

        <div className="mt-auto pt-6 border-t border-[var(--border-subtle)]">
          <div className="rounded-xl p-3 bg-[var(--bg-card)] border border-[var(--border-subtle)] text-xs space-y-1">
            <div className="flex items-center gap-2 font-semibold text-[var(--text-primary)]">
              <span className="w-2 h-2 rounded-full bg-emerald-400 animate-pulse" />
              PostgreSQL + Airflow Live
            </div>
            <p className="text-[var(--text-muted)] leading-relaxed">
              8 cities · 90-day batch + 15-min polling · US AQI standard
            </p>
          </div>
        </div>
      </aside>

      {/* Mobile Drawer */}
      <AnimatePresence>
        {mobileOpen ? (
          <>
            <motion.div
              initial={{ opacity: 0 }}
              animate={{ opacity: 1 }}
              exit={{ opacity: 0 }}
              onClick={() => setMobileOpen(false)}
              className="fixed inset-0 z-40 bg-black/60 backdrop-blur-sm lg:hidden"
            />
            <motion.aside
              initial={{ x: -280 }}
              animate={{ x: 0 }}
              exit={{ x: -280 }}
              transition={{ type: "spring", damping: 28, stiffness: 280 }}
              className="fixed inset-y-0 left-0 z-50 w-72 bg-[var(--bg-sidebar)] border-r border-[var(--border-subtle)] p-4 overflow-y-auto lg:hidden"
            >
              <div className="flex items-center justify-between mb-6 px-1">
                <div className="flex items-center gap-2.5">
                  <div className="w-8 h-8 rounded-xl bg-gradient-to-br from-[#8B5CF6] to-[#38BDF8] flex items-center justify-center text-white">
                    <Database className="w-4 h-4" />
                  </div>
                  <span className="text-sm font-bold">AeroPulse India</span>
                </div>
                <button
                  type="button"
                  aria-label="Close navigation menu"
                  onClick={() => setMobileOpen(false)}
                  className="p-2 rounded-lg hover:bg-white/10"
                >
                  <X className="w-5 h-5" />
                </button>
              </div>
              <NavLinks pathname={pathname} onNavigate={() => setMobileOpen(false)} />
            </motion.aside>
          </>
        ) : null}
      </AnimatePresence>

      {/* Main Content Area */}
      <div className="flex-1 flex flex-col min-w-0">
        <header className="sticky top-0 z-30 border-b border-[var(--border-subtle)] bg-[var(--bg-header)] backdrop-blur-xl px-4 sm:px-6 lg:px-8 py-3.5">
          <div className="max-w-7xl mx-auto flex flex-wrap items-center justify-between gap-3">
            <div className="flex items-center gap-3 min-w-0">
              <button
                type="button"
                aria-label="Open navigation menu"
                onClick={() => setMobileOpen(true)}
                className="lg:hidden p-2 rounded-xl border border-[var(--border-subtle)] hover:bg-white/5"
              >
                <Menu className="w-5 h-5" />
              </button>
              <div className="min-w-0">
                <h1 className="text-lg sm:text-xl font-bold tracking-tight truncate">{title}</h1>
                {subtitle ? (
                  <p className="text-xs text-[var(--text-secondary)] truncate">{subtitle}</p>
                ) : null}
              </div>
            </div>

            <div className="flex items-center gap-2.5">
              {headerRight}
              <button
                type="button"
                aria-label={`Switch to ${theme === "dark" ? "light" : "dark"} mode`}
                onClick={toggleTheme}
                className="inline-flex items-center gap-2 px-3 py-2 rounded-xl border border-[var(--border-subtle)] bg-[var(--bg-card)] text-xs font-semibold hover:border-[#8B5CF6]/50 transition"
              >
                {theme === "dark" ? (
                  <>
                    <Sun className="w-4 h-4 text-amber-400" />
                    <span className="hidden sm:inline">Light</span>
                  </>
                ) : (
                  <>
                    <Moon className="w-4 h-4 text-violet-500" />
                    <span className="hidden sm:inline">Dark</span>
                  </>
                )}
              </button>
            </div>
          </div>
        </header>

        <main className="flex-1 px-4 sm:px-6 lg:px-8 py-6">
          <motion.div
            key={pathname}
            initial={reduceMotion ? false : { opacity: 0, y: 8 }}
            animate={{ opacity: 1, y: 0 }}
            transition={{ duration: 0.25 }}
            className="max-w-7xl mx-auto space-y-6"
          >
            {children}
          </motion.div>
        </main>
      </div>
    </div>
  );
}
