"use client";

import { useEffect, useState } from "react";
import Link from "next/link";
import { usePathname } from "next/navigation";
import {
  Database,
  Files,
  LayoutDashboard,
  Menu,
  Server,
  X,
} from "lucide-react";
import { getCoordinatorUrl } from "@/lib/config";
import { getHealthReady } from "@/lib/api";

interface NavItem {
  href: string;
  label: string;
  description: string;
  icon: typeof LayoutDashboard;
}

const NAV_ITEMS: NavItem[] = [
  {
    href: "/",
    label: "Overview",
    description: "Cluster readiness & metrics",
    icon: LayoutDashboard,
  },
  {
    href: "/files",
    label: "Files",
    description: "Upload, download & manage",
    icon: Files,
  },
  {
    href: "/nodes",
    label: "Nodes",
    description: "Registry & health probes",
    icon: Server,
  },
];

type CoordinatorIndicator = "loading" | "ready" | "not_ready" | "unreachable";

function StatusDot({ state }: { state: CoordinatorIndicator }) {
  const color =
    state === "ready"
      ? "bg-emerald-400"
      : state === "not_ready"
        ? "bg-amber-400"
        : state === "unreachable"
          ? "bg-rose-400"
          : "bg-slate-500 animate-pulse";
  const label =
    state === "ready"
      ? "Coordinator ready"
      : state === "not_ready"
        ? "Coordinator degraded"
        : state === "unreachable"
          ? "Coordinator unreachable"
          : "Checking coordinator";

  return (
    <div className="flex items-center gap-2 text-xs text-slate-300">
      <span className={`h-2 w-2 shrink-0 rounded-full ${color}`} aria-hidden="true" />
      <span className="truncate font-medium">{label}</span>
    </div>
  );
}

export function AppShell({ children }: { children: React.ReactNode }) {
  const pathname = usePathname();
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [coordinatorState, setCoordinatorState] =
    useState<CoordinatorIndicator>("loading");
  const coordinatorUrl = getCoordinatorUrl();

  useEffect(() => {
    let active = true;
    getHealthReady()
      .then(({ health }) => {
        if (!active) return;
        setCoordinatorState(health.status === "ready" ? "ready" : "not_ready");
      })
      .catch(() => {
        if (!active) return;
        setCoordinatorState("unreachable");
      });
    return () => {
      active = false;
    };
  }, [pathname]);

  return (
    <div className="flex min-h-screen bg-[#060b14] text-slate-100">
      {/* Desktop sidebar */}
      <aside className="hidden w-64 shrink-0 flex-col border-r border-[#172338] bg-[#080f1c] lg:flex">
        <div className="flex h-16 items-center gap-3 border-b border-[#172338] px-5">
          <div className="flex h-8 w-8 items-center justify-center rounded-lg border border-blue-500/35 bg-blue-500/15 text-blue-400">
            <Database className="h-4 w-4" aria-hidden="true" />
          </div>
          <div className="min-w-0">
            <p className="truncate text-sm font-semibold tracking-tight text-slate-100">
              DistributedFS
            </p>
            <p className="truncate text-[11px] text-slate-400">
              Storage Console
            </p>
          </div>
        </div>

        <nav aria-label="Primary navigation" className="flex-1 space-y-1 p-3">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const active =
              item.href === "/"
                ? pathname === "/"
                : pathname.startsWith(item.href);
            return (
              <Link
                key={item.href}
                href={item.href}
                className={`group flex items-center gap-3 rounded-lg border px-3 py-2.5 transition-colors ${
                  active
                    ? "border-blue-500/30 bg-blue-500/12 text-blue-100"
                    : "border-transparent text-slate-400 hover:border-[#1c2a42] hover:bg-[#0c1424] hover:text-slate-100"
                }`}
              >
                <Icon
                  className={`h-4 w-4 shrink-0 ${
                    active
                      ? "text-blue-400"
                      : "text-slate-500 group-hover:text-slate-300"
                  }`}
                  aria-hidden="true"
                />
                <div className="min-w-0">
                  <p className="text-sm font-medium leading-none">{item.label}</p>
                  <p
                    className={`mt-1 truncate text-[11px] ${
                      active ? "text-blue-200/70" : "text-slate-500"
                    }`}
                  >
                    {item.description}
                  </p>
                </div>
              </Link>
            );
          })}
        </nav>

        <div className="border-t border-[#172338] p-4">
          <div className="rounded-lg border border-[#1c2a42] bg-[#0c1424] p-3">
            <StatusDot state={coordinatorState} />
            <p
              className="mt-1.5 truncate font-mono text-[11px] text-slate-500"
              title={coordinatorUrl}
            >
              {coordinatorUrl}
            </p>
          </div>
        </div>
      </aside>

      {/* Mobile drawer */}
      {mobileMenuOpen && (
        <div className="fixed inset-0 z-50 lg:hidden">
          <div
            className="fixed inset-0 bg-black/65 backdrop-blur-[2px]"
            onClick={() => setMobileMenuOpen(false)}
          />
          <aside className="fixed inset-y-0 left-0 flex w-72 max-w-[82vw] flex-col border-r border-[#172338] bg-[#080f1c] shadow-2xl">
            <div className="flex h-14 items-center justify-between border-b border-[#172338] px-4">
              <div className="flex items-center gap-2.5">
                <div className="flex h-7 w-7 items-center justify-center rounded-md border border-blue-500/35 bg-blue-500/15 text-blue-400">
                  <Database className="h-4 w-4" aria-hidden="true" />
                </div>
                <span className="text-sm font-semibold text-slate-100">
                  DistributedFS
                </span>
              </div>
              <button
                type="button"
                aria-label="Close navigation menu"
                onClick={() => setMobileMenuOpen(false)}
                className="rounded-md p-1.5 text-slate-400 hover:bg-slate-800 hover:text-slate-100"
              >
                <X className="h-4 w-4" aria-hidden="true" />
              </button>
            </div>
            <nav aria-label="Mobile navigation" className="flex-1 space-y-1 p-3">
              {NAV_ITEMS.map((item) => {
                const Icon = item.icon;
                const active =
                  item.href === "/"
                    ? pathname === "/"
                    : pathname.startsWith(item.href);
                return (
                  <Link
                    key={item.href}
                    href={item.href}
                    onClick={() => setMobileMenuOpen(false)}
                    className={`flex items-center gap-3 rounded-lg border px-3 py-2.5 text-sm font-medium ${
                      active
                        ? "border-blue-500/30 bg-blue-500/12 text-blue-100"
                        : "border-transparent text-slate-400 hover:bg-[#0c1424] hover:text-slate-100"
                    }`}
                  >
                    <Icon
                      className={`h-4 w-4 ${active ? "text-blue-400" : "text-slate-500"}`}
                      aria-hidden="true"
                    />
                    {item.label}
                  </Link>
                );
              })}
            </nav>
            <div className="border-t border-[#172338] p-4">
              <StatusDot state={coordinatorState} />
              <p className="mt-1 truncate font-mono text-[11px] text-slate-500">
                {coordinatorUrl}
              </p>
            </div>
          </aside>
        </div>
      )}

      {/* Main area */}
      <div className="flex min-w-0 flex-1 flex-col">
        {/* Mobile header */}
        <header className="sticky top-0 z-30 flex h-14 items-center justify-between border-b border-[#172338] bg-[#080f1c]/95 px-4 backdrop-blur lg:hidden">
          <div className="flex items-center gap-3">
            <button
              type="button"
              aria-label="Open navigation menu"
              onClick={() => setMobileMenuOpen(true)}
              className="rounded-md border border-[#1c2a42] bg-[#0c1424] p-1.5 text-slate-300 hover:text-white"
            >
              <Menu className="h-4 w-4" aria-hidden="true" />
            </button>
            <span className="text-sm font-semibold tracking-tight text-slate-100">
              DistributedFS
            </span>
          </div>
          <StatusDot state={coordinatorState} />
        </header>

        <main className="mx-auto w-full max-w-6xl flex-1 px-4 py-6 sm:px-6 lg:px-8 lg:py-8">
          {children}
        </main>
      </div>
    </div>
  );
}
