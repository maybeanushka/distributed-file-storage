"use client";

import { useCallback, useEffect, useState } from "react";
import Link from "next/link";
import {
  Activity,
  ArrowRight,
  ArrowUpDown,
  Download,
  Files,
  HardDrive,
  Info,
  RefreshCw,
  Server,
  ShieldCheck,
  Upload,
  Wrench,
} from "lucide-react";
import {
  ApiError,
  getHealthReady,
  getMetrics,
  listFiles,
} from "@/lib/api";
import { getFileDownloadUrl } from "@/lib/config";
import {
  formatAverageDuration,
  formatBytes,
  formatDurationMs,
  formatPercent,
  formatTimestamp,
  truncateId,
} from "@/lib/format";
import type {
  FileListItem,
  HealthReadyResponse,
  MetricsResponse,
} from "@/lib/types";
import { ErrorBanner } from "./ErrorBanner";
import { MetricCard } from "./MetricCard";
import { StatusBadge } from "./StatusBadge";

interface OverviewError {
  message: string;
  status?: number;
  requestId?: string | null;
}

export function OverviewDashboard() {
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [health, setHealth] = useState<HealthReadyResponse | null>(null);
  const [metrics, setMetrics] = useState<MetricsResponse | null>(null);
  const [files, setFiles] = useState<FileListItem[] | null>(null);
  const [errors, setErrors] = useState<OverviewError[]>([]);
  const [lastUpdated, setLastUpdated] = useState<string | null>(null);

  const fetchSnapshot = useCallback(async (isManual: boolean) => {
    if (isManual) setRefreshing(true);
    const nextErrors: OverviewError[] = [];

    const [healthRes, metricsRes, filesRes] = await Promise.allSettled([
      getHealthReady(),
      getMetrics(),
      listFiles(),
    ]);

    if (healthRes.status === "fulfilled") {
      setHealth(healthRes.value.health);
    } else {
      setHealth(null);
      const err = healthRes.reason;
      nextErrors.push(
        err instanceof ApiError
          ? { message: `Health check: ${err.detail}`, status: err.status, requestId: err.requestId }
          : { message: "Health check failed unexpectedly." },
      );
    }

    if (metricsRes.status === "fulfilled") {
      setMetrics(metricsRes.value);
    } else {
      setMetrics(null);
      const err = metricsRes.reason;
      nextErrors.push(
        err instanceof ApiError
          ? { message: `Metrics: ${err.detail}`, status: err.status, requestId: err.requestId }
          : { message: "Metrics request failed unexpectedly." },
      );
    }

    if (filesRes.status === "fulfilled") {
      setFiles(filesRes.value);
    } else {
      setFiles(null);
      const err = filesRes.reason;
      nextErrors.push(
        err instanceof ApiError
          ? { message: `File list: ${err.detail}`, status: err.status, requestId: err.requestId }
          : { message: "File list request failed unexpectedly." },
      );
    }

    setErrors(nextErrors);
    setLastUpdated(new Date().toISOString());
    setLoading(false);
    setRefreshing(false);
  }, []);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      void fetchSnapshot(false);
    }, 0);
    return () => window.clearTimeout(timer);
  }, [fetchSnapshot]);

  const totalFiles = files?.length ?? 0;
  const logicalStorageBytes =
    files?.reduce((sum, item) => sum + item.size, 0) ?? 0;

  const recentFiles = files
    ? [...files]
        .sort((a, b) => {
          const ta = a.uploaded_at ? Date.parse(a.uploaded_at) : 0;
          const tb = b.uploaded_at ? Date.parse(b.uploaded_at) : 0;
          return tb - ta;
        })
        .slice(0, 5)
    : [];

  const uploadTotal =
    metrics ? metrics.uploads.success + metrics.uploads.failure : 0;
  const downloadTotal =
    metrics ? metrics.downloads.success + metrics.downloads.failure : 0;

  return (
    <div className="space-y-6">
      {/* Header */}
      <div className="flex flex-col gap-3 border-b border-[#172338] pb-5 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-slate-100">
            Cluster Overview
          </h1>
          <p className="mt-1 text-sm text-slate-400">
            Coordinator readiness, registered nodes, logical storage, and live
            in-memory operational counters.
          </p>
        </div>
        <div className="flex items-center gap-3">
          {lastUpdated && (
            <span className="font-mono text-[11px] text-slate-500">
              Updated {formatTimestamp(lastUpdated)}
            </span>
          )}
          <button
            type="button"
            disabled={loading || refreshing}
            onClick={() => void fetchSnapshot(true)}
            className="inline-flex items-center gap-1.5 rounded-md border border-[#243654] bg-[#0c1424] px-3 py-1.5 text-xs font-medium text-slate-200 transition-colors hover:border-[#324a73] hover:bg-[#121e34] disabled:opacity-50"
          >
            <RefreshCw
              className={`h-3.5 w-3.5 ${refreshing ? "animate-spin" : ""}`}
              aria-hidden="true"
            />
            Refresh
          </button>
        </div>
      </div>

      {/* Errors */}
      {errors.length > 0 && (
        <div className="space-y-2.5">
          {errors.map((err, idx) => (
            <ErrorBanner
              key={`${err.message}-${idx}`}
              title="Coordinator request error"
              message={err.message}
              status={err.status}
              requestId={err.requestId}
              onRetry={() => void fetchSnapshot(true)}
            />
          ))}
        </div>
      )}

      {/* Top KPI Grid */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <MetricCard
          label="Coordinator"
          value={
            health
              ? health.status === "ready"
                ? "Ready"
                : "Not Ready"
              : "—"
          }
          sublabel={
            health
              ? `DB: ${health.checks.database} · Config: ${health.checks.config}`
              : "GET /health/ready unavailable"
          }
          icon={ShieldCheck}
          loading={loading}
          tone={
            !health
              ? "rose"
              : health.status === "ready"
                ? "emerald"
                : "rose"
          }
        />

        <MetricCard
          label="Storage Nodes"
          value={
            metrics
              ? metrics.nodes.status === "unavailable"
                ? "—"
                : `${metrics.nodes.active} / ${metrics.nodes.total}`
              : "—"
          }
          sublabel={
            metrics
              ? metrics.nodes.status === "unavailable"
                ? "Database unavailable for node counts"
                : `${metrics.nodes.active} active · ${metrics.nodes.inactive} inactive`
              : "GET /metrics unavailable"
          }
          icon={Server}
          loading={loading}
          tone={
            !metrics || metrics.nodes.status === "unavailable"
              ? "rose"
              : metrics.nodes.inactive > 0
                ? "amber"
                : "emerald"
          }
        />

        <MetricCard
          label="Active Files"
          value={files ? String(totalFiles) : "—"}
          sublabel={
            files
              ? "Excludes files currently being deleted"
              : "GET /files unavailable"
          }
          icon={Files}
          loading={loading}
          tone="blue"
        />

        <MetricCard
          label="Logical Storage"
          value={files ? formatBytes(logicalStorageBytes) : "—"}
          sublabel="Sum of active file sizes (excludes replication overhead)"
          icon={HardDrive}
          loading={loading}
          tone="blue"
        />
      </div>

      {/* Health checks detail panel */}
      <section className="rounded-lg border border-[#1c2a42] bg-[#0c1424] p-5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <Activity className="h-4 w-4 text-blue-400" aria-hidden="true" />
            <h2 className="text-sm font-semibold text-slate-100">
              Coordinator Readiness
            </h2>
          </div>
          {health && <StatusBadge variant={health.status} />}
        </div>

        {loading ? (
          <div className="mt-4 grid grid-cols-1 gap-3 sm:grid-cols-3">
            {[0, 1, 2].map((i) => (
              <div
                key={i}
                className="h-14 animate-pulse rounded-md border border-[#172338] bg-[#080f1c]"
              />
            ))}
          </div>
        ) : health ? (
          <div className="mt-4 grid grid-cols-1 gap-3 sm:grid-cols-3">
            <div className="flex items-center justify-between rounded-md border border-[#1a2840] bg-[#080f1c] px-4 py-3">
              <div>
                <p className="text-[11px] uppercase tracking-wider text-slate-500">
                  Service
                </p>
                <p className="mt-0.5 font-mono text-xs text-slate-200">
                  {health.service}
                </p>
              </div>
              <StatusBadge variant={health.status} />
            </div>

            <div className="flex items-center justify-between rounded-md border border-[#1a2840] bg-[#080f1c] px-4 py-3">
              <div>
                <p className="text-[11px] uppercase tracking-wider text-slate-500">
                  PostgreSQL
                </p>
                <p className="mt-0.5 font-mono text-xs text-slate-200">
                  database
                </p>
              </div>
              <StatusBadge variant={health.checks.database} />
            </div>

            <div className="flex items-center justify-between rounded-md border border-[#1a2840] bg-[#080f1c] px-4 py-3">
              <div>
                <p className="text-[11px] uppercase tracking-wider text-slate-500">
                  Runtime Config
                </p>
                <p className="mt-0.5 font-mono text-xs text-slate-200">
                  config
                </p>
              </div>
              <StatusBadge variant={health.checks.config} />
            </div>
          </div>
        ) : (
          <p className="mt-3 text-xs text-slate-400">
            Unable to load readiness status from <code className="font-mono">/health/ready</code>.
          </p>
        )}
      </section>

      {/* Honest Data Scope Notice */}
      <div className="flex items-start gap-2.5 rounded-lg border border-blue-500/20 bg-blue-950/20 px-4 py-3 text-xs leading-relaxed text-slate-300">
        <Info className="mt-0.5 h-4 w-4 shrink-0 text-blue-400" aria-hidden="true" />
        <p>
          <span className="font-medium text-slate-100">About these metrics:</span>{" "}
          Counters below come from coordinator in-memory state (<code className="font-mono text-blue-300">GET /metrics</code>)
          and <strong className="font-medium text-slate-100">reset whenever the coordinator restarts</strong>.{" "}
          <strong className="font-medium text-slate-100">Logical Storage</strong> is
          the sum of active file sizes, not physical replicated disk footprint —
          per-node disk usage, replica counts, and detailed repair summaries are not
          currently exposed by the backend API.
        </p>
      </div>

      {/* Operational Metrics Grid */}
      <section className="space-y-3">
        <h2 className="text-sm font-semibold text-slate-100">
          Operational Metrics
        </h2>
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
          <MetricCard
            label="Uploads"
            value={metrics ? String(uploadTotal) : "—"}
            sublabel={
              metrics
                ? `${metrics.uploads.success} ok · ${metrics.uploads.failure} failed · ${metrics.uploads.active} active · avg ${formatAverageDuration(metrics.uploads.total_duration_ms, uploadTotal)}`
                : "Unavailable"
            }
            icon={Upload}
            loading={loading}
            tone="blue"
          />

          <MetricCard
            label="Downloads"
            value={metrics ? String(downloadTotal) : "—"}
            sublabel={
              metrics
                ? `${metrics.downloads.success} ok · ${metrics.downloads.failure} failed · ${formatPercent(metrics.downloads.success, downloadTotal)} success · avg ${formatAverageDuration(metrics.downloads.total_duration_ms, downloadTotal)}`
                : "Unavailable"
            }
            icon={Download}
            loading={loading}
            tone="blue"
          />

          <MetricCard
            label="Repair Cycles"
            value={metrics ? String(metrics.repair.cycles) : "—"}
            sublabel={
              metrics
                ? `${metrics.repair.failures} failures · avg ${formatAverageDuration(metrics.repair.total_duration_ms, metrics.repair.cycles)} · total ${formatDurationMs(metrics.repair.total_duration_ms)}`
                : "Unavailable"
            }
            icon={Wrench}
            loading={loading}
            tone={
              metrics && metrics.repair.failures > 0 ? "amber" : "default"
            }
          />

          <MetricCard
            label="Storage Requests"
            value={metrics ? String(metrics.storage_requests.total) : "—"}
            sublabel={
              metrics
                ? `${metrics.storage_requests.failures} failed · avg ${formatAverageDuration(metrics.storage_requests.total_duration_ms, metrics.storage_requests.total)}`
                : "Unavailable"
            }
            icon={ArrowUpDown}
            loading={loading}
            tone={
              metrics && metrics.storage_requests.failures > 0
                ? "amber"
                : "default"
            }
          />
        </div>
      </section>

      {/* Recent Files */}
      <section className="rounded-lg border border-[#1c2a42] bg-[#0c1424]">
        <div className="flex items-center justify-between border-b border-[#172338] px-5 py-4">
          <div>
            <h2 className="text-sm font-semibold text-slate-100">
              Recent Files
            </h2>
            <p className="mt-0.5 text-xs text-slate-400">
              Latest active files from <code className="font-mono text-slate-300">GET /files</code>
            </p>
          </div>
          <Link
            href="/files"
            className="inline-flex items-center gap-1 text-xs font-medium text-blue-400 transition-colors hover:text-blue-300"
          >
            Manage files
            <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
          </Link>
        </div>

        {loading ? (
          <div className="space-y-2 p-5">
            {[0, 1, 2].map((i) => (
              <div
                key={i}
                className="h-10 animate-pulse rounded bg-[#080f1c]"
              />
            ))}
          </div>
        ) : !files ? (
          <div className="px-5 py-8 text-center text-xs text-slate-400">
            Could not load file listing.
          </div>
        ) : recentFiles.length === 0 ? (
          <div className="px-5 py-10 text-center">
            <p className="text-sm font-medium text-slate-300">
              No active files stored yet
            </p>
            <p className="mt-1 text-xs text-slate-500">
              Upload a file from the Files view to replicate it across active
              storage nodes.
            </p>
            <Link
              href="/files"
              className="mt-4 inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-blue-500"
            >
              Go to Files
            </Link>
          </div>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-[#172338] bg-[#080f1c]/70 text-[11px] uppercase tracking-wider text-slate-400">
                <tr>
                  <th className="px-5 py-2.5 font-medium">Filename</th>
                  <th className="px-4 py-2.5 font-medium">File ID</th>
                  <th className="px-4 py-2.5 font-medium">Size</th>
                  <th className="px-4 py-2.5 font-medium">Primary Node</th>
                  <th className="px-4 py-2.5 font-medium">Uploaded</th>
                  <th className="px-5 py-2.5 text-right font-medium">Action</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[#172338]">
                {recentFiles.map((file) => (
                  <tr
                    key={file.file_id}
                    className="transition-colors hover:bg-[#101b30]/70"
                  >
                    <td className="max-w-[220px] truncate px-5 py-3 font-medium text-slate-100">
                      {file.filename}
                    </td>
                    <td className="px-4 py-3 font-mono text-slate-400" title={file.file_id}>
                      {truncateId(file.file_id)}
                    </td>
                    <td className="whitespace-nowrap px-4 py-3 font-mono text-slate-300 tabular-nums">
                      {formatBytes(file.size)}
                    </td>
                    <td className="whitespace-nowrap px-4 py-3 font-mono text-slate-300">
                      {file.node_id}
                    </td>
                    <td className="whitespace-nowrap px-4 py-3 font-mono text-slate-400">
                      {formatTimestamp(file.uploaded_at)}
                    </td>
                    <td className="whitespace-nowrap px-5 py-3 text-right">
                      <a
                        href={getFileDownloadUrl(file.file_id)}
                        download={file.filename}
                        className="inline-flex items-center gap-1 rounded border border-[#243654] bg-[#080f1c] px-2.5 py-1 text-[11px] font-medium text-slate-200 transition-colors hover:border-blue-500/40 hover:text-blue-200"
                      >
                        <Download className="h-3 w-3" aria-hidden="true" />
                        Download
                      </a>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  );
}
