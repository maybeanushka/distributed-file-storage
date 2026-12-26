"use client";

import { useCallback, useEffect, useState } from "react";
import {
  Activity,
  CheckCircle2,
  Info,
  Plus,
  RefreshCw,
  Trash2,
  X,
} from "lucide-react";
import {
  ApiError,
  deregisterNode,
  listNodes,
  probeNodesHealth,
} from "@/lib/api";
import { formatTimestamp } from "@/lib/format";
import type { NodeHealthProbeItem, StorageNodeItem } from "@/lib/types";
import { ConfirmDialog } from "./ConfirmDialog";
import { CopyButton } from "./CopyButton";
import { ErrorBanner } from "./ErrorBanner";
import { RegisterNodeModal } from "./RegisterNodeModal";
import { StatusBadge } from "./StatusBadge";

export function NodesView() {
  const [nodes, setNodes] = useState<StorageNodeItem[]>([]);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [probing, setProbing] = useState(false);
  const [probeMap, setProbeMap] = useState<Record<string, NodeHealthProbeItem>>(
    {},
  );
  const [lastProbedAt, setLastProbedAt] = useState<string | null>(null);

  const [error, setError] = useState<{
    message: string;
    status?: number;
    requestId?: string | null;
  } | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const [registerOpen, setRegisterOpen] = useState(false);
  const [deregisterTarget, setDeregisterTarget] =
    useState<StorageNodeItem | null>(null);
  const [deregistering, setDeregistering] = useState(false);
  const [deregisterError, setDeregisterError] = useState<{
    message: string;
    status?: number;
    requestId?: string | null;
  } | null>(null);

  const loadNodes = useCallback(async (isManual: boolean) => {
    if (isManual) setRefreshing(true);
    setError(null);
    try {
      const data = await listNodes();
      setNodes(data);
    } catch (err) {
      if (err instanceof ApiError) {
        setError({
          message: err.detail,
          status: err.status,
          requestId: err.requestId,
        });
      } else {
        setError({ message: "Failed to load registered storage nodes." });
      }
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, []);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      void loadNodes(false);
    }, 0);
    return () => window.clearTimeout(timer);
  }, [loadNodes]);

  async function handleRunProbe() {
    setProbing(true);
    setError(null);
    setNotice(null);
    try {
      const { nodes: results } = await probeNodesHealth();
      const nextMap: Record<string, NodeHealthProbeItem> = {};
      for (const item of results) {
        nextMap[item.node_id] = item;
      }
      setProbeMap(nextMap);
      setLastProbedAt(new Date().toISOString());
      setNotice(
        `Health probe completed for ${results.length} node${results.length === 1 ? "" : "s"}. Registered statuses refreshed.`,
      );
      await loadNodes(true);
    } catch (err) {
      if (err instanceof ApiError) {
        setError({
          message: `Health probe failed: ${err.detail}`,
          status: err.status,
          requestId: err.requestId,
        });
      } else {
        setError({ message: "Unexpected error running node health probe." });
      }
    } finally {
      setProbing(false);
    }
  }

  async function confirmDeregister() {
    if (!deregisterTarget) return;
    setDeregistering(true);
    setDeregisterError(null);
    setNotice(null);
    try {
      await deregisterNode(deregisterTarget.node_id);
      setProbeMap((prev) => {
        const copy = { ...prev };
        delete copy[deregisterTarget.node_id];
        return copy;
      });
      setNotice(`Deregistered node "${deregisterTarget.node_id}".`);
      setDeregisterTarget(null);
      await loadNodes(true);
    } catch (err) {
      if (err instanceof ApiError) {
        setDeregisterError({
          message: err.detail,
          status: err.status,
          requestId: err.requestId,
        });
      } else {
        setDeregisterError({
          message: "Unexpected error deregistering storage node.",
        });
      }
    } finally {
      setDeregistering(false);
    }
  }

  const activeCount = nodes.filter((n) => n.status === "active").length;
  const inactiveCount = nodes.length - activeCount;

  return (
    <div className="space-y-6">
      {/* Header */}
      <div className="flex flex-col gap-3 border-b border-[#172338] pb-5 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-slate-100">
            Storage Nodes
          </h1>
          <p className="mt-1 text-sm text-slate-400">
            Manage registered storage nodes and run on-demand readiness probes.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            disabled={loading || refreshing || probing}
            onClick={() => void loadNodes(true)}
            className="inline-flex items-center gap-1.5 rounded-md border border-[#243654] bg-[#0c1424] px-3 py-1.5 text-xs font-medium text-slate-200 transition-colors hover:border-[#324a73] hover:bg-[#121e34] disabled:opacity-50"
          >
            <RefreshCw
              className={`h-3.5 w-3.5 ${refreshing ? "animate-spin" : ""}`}
              aria-hidden="true"
            />
            Refresh list
          </button>

          <button
            type="button"
            disabled={loading || probing}
            onClick={() => void handleRunProbe()}
            className="inline-flex items-center gap-1.5 rounded-md border border-blue-500/35 bg-blue-500/12 px-3 py-1.5 text-xs font-medium text-blue-200 transition-colors hover:bg-blue-500/20 disabled:opacity-50"
          >
            <Activity
              className={`h-3.5 w-3.5 ${probing ? "animate-pulse" : ""}`}
              aria-hidden="true"
            />
            {probing ? "Probing nodes…" : "Check node health"}
          </button>

          <button
            type="button"
            onClick={() => setRegisterOpen(true)}
            className="inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3 py-1.5 text-xs font-medium text-white transition-colors hover:bg-blue-500"
          >
            <Plus className="h-3.5 w-3.5" aria-hidden="true" />
            Register node
          </button>
        </div>
      </div>

      {/* Explicit behavior notice */}
      <div className="flex items-start gap-2.5 rounded-lg border border-blue-500/20 bg-blue-950/20 px-4 py-3 text-xs leading-relaxed text-slate-300">
        <Info className="mt-0.5 h-4 w-4 shrink-0 text-blue-400" aria-hidden="true" />
        <p>
          <span className="font-medium text-slate-100">On-demand probing:</span>{" "}
          <code className="font-mono text-blue-300">GET /nodes/health</code>{" "}
          actively probes every node&apos;s <code className="font-mono">/health/ready</code>{" "}
          endpoint and persists updated status in PostgreSQL, so it is{" "}
          <strong className="font-medium text-slate-100">never polled automatically</strong>.{" "}
          Per-node disk usage and chunk counts are not exposed by the coordinator API.
        </p>
      </div>

      {notice && (
        <div
          role="status"
          className="flex items-center justify-between gap-3 rounded-lg border border-emerald-500/25 bg-emerald-950/25 px-4 py-2.5 text-xs text-emerald-200"
        >
          <span className="inline-flex items-center gap-2">
            <CheckCircle2 className="h-4 w-4 text-emerald-400" aria-hidden="true" />
            {notice}
          </span>
          <button
            type="button"
            onClick={() => setNotice(null)}
            aria-label="Dismiss notification"
            className="rounded p-1 text-emerald-300/70 hover:bg-emerald-500/15"
          >
            <X className="h-3.5 w-3.5" aria-hidden="true" />
          </button>
        </div>
      )}

      {error && (
        <ErrorBanner
          title="Node operation error"
          message={error.message}
          status={error.status}
          requestId={error.requestId}
          onRetry={() => void loadNodes(true)}
          onDismiss={() => setError(null)}
        />
      )}

      {/* Nodes Table */}
      <section className="rounded-lg border border-[#1c2a42] bg-[#0c1424]">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[#172338] px-5 py-4">
          <div>
            <h2 className="text-sm font-semibold text-slate-100">
              Registered nodes{" "}
              <span className="ml-1 font-mono text-xs font-normal text-slate-400 tabular-nums">
                ({nodes.length} total · {activeCount} active · {inactiveCount}{" "}
                inactive)
              </span>
            </h2>
            {lastProbedAt && (
              <p className="mt-0.5 font-mono text-[11px] text-slate-500">
                Last manual health probe: {formatTimestamp(lastProbedAt)}
              </p>
            )}
          </div>
        </div>

        {loading ? (
          <div className="space-y-2 p-5">
            {[0, 1].map((i) => (
              <div
                key={i}
                className="h-12 animate-pulse rounded bg-[#080f1c]"
              />
            ))}
          </div>
        ) : nodes.length === 0 ? (
          <div className="px-5 py-12 text-center">
            <p className="text-sm font-medium text-slate-300">
              No storage nodes registered
            </p>
            <p className="mt-1 text-xs text-slate-500">
              Register at least two active nodes to satisfy the default
              replication factor.
            </p>
            <button
              type="button"
              onClick={() => setRegisterOpen(true)}
              className="mt-4 inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-blue-500"
            >
              <Plus className="h-3.5 w-3.5" aria-hidden="true" />
              Register node
            </button>
          </div>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-[#172338] bg-[#080f1c]/70 text-[11px] uppercase tracking-wider text-slate-400">
                <tr>
                  <th className="px-5 py-2.5 font-medium">Node ID</th>
                  <th className="px-4 py-2.5 font-medium">Internal URL</th>
                  <th className="px-4 py-2.5 font-medium">Registered Status</th>
                  <th className="px-4 py-2.5 font-medium">Last Probe State</th>
                  <th className="px-5 py-2.5 text-right font-medium">
                    Actions
                  </th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[#172338]">
                {nodes.map((node) => {
                  const probe = probeMap[node.node_id];
                  return (
                    <tr
                      key={node.node_id}
                      className="transition-colors hover:bg-[#101b30]/70"
                    >
                      <td className="whitespace-nowrap px-5 py-3 font-mono font-medium text-slate-100">
                        {node.node_id}
                      </td>
                      <td className="whitespace-nowrap px-4 py-3">
                        <div className="inline-flex items-center gap-1 font-mono text-slate-300">
                          <span>{node.url}</span>
                          <CopyButton value={node.url} label="Copy node URL" />
                        </div>
                      </td>
                      <td className="whitespace-nowrap px-4 py-3">
                        <StatusBadge variant={node.status} />
                      </td>
                      <td className="whitespace-nowrap px-4 py-3">
                        {probe ? (
                          <StatusBadge variant={probe.state} />
                        ) : (
                          <span className="text-[11px] text-slate-500">
                            Not probed yet
                          </span>
                        )}
                      </td>
                      <td className="whitespace-nowrap px-5 py-3 text-right">
                        <button
                          type="button"
                          onClick={() => {
                            setDeregisterError(null);
                            setDeregisterTarget(node);
                          }}
                          className="inline-flex items-center gap-1 rounded border border-rose-500/25 bg-rose-500/8 px-2.5 py-1.5 text-[11px] font-medium text-rose-300 transition-colors hover:border-rose-500/45 hover:bg-rose-500/15 hover:text-rose-200"
                        >
                          <Trash2 className="h-3 w-3" aria-hidden="true" />
                          Deregister
                        </button>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <RegisterNodeModal
        open={registerOpen}
        onClose={() => setRegisterOpen(false)}
        onRegistered={(created) => {
          setNotice(
            `Registered node "${created.node_id}" (${created.url}).`,
          );
          void loadNodes(true);
        }}
      />

      <ConfirmDialog
        open={deregisterTarget !== null}
        title="Deregister storage node?"
        description={
          deregisterTarget
            ? `Remove "${deregisterTarget.node_id}" (${deregisterTarget.url}) from the coordinator registry. The backend will reject this with HTTP 409 if any chunk replicas are still stored on the node.`
            : ""
        }
        confirmLabel="Deregister node"
        busy={deregistering}
        danger
        error={deregisterError}
        onConfirm={() => void confirmDeregister()}
        onCancel={() => {
          if (deregistering) return;
          setDeregisterError(null);
          setDeregisterTarget(null);
        }}
      />
    </div>
  );
}
