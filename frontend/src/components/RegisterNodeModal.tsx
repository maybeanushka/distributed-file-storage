"use client";

import { useEffect, useState } from "react";
import { Loader2, Server, X } from "lucide-react";
import { ApiError, registerNode } from "@/lib/api";
import type { NodeStatus, StorageNodeItem } from "@/lib/types";

interface RegisterNodeModalProps {
  open: boolean;
  onClose: () => void;
  onRegistered: (node: StorageNodeItem) => void;
}

export function RegisterNodeModal({
  open,
  onClose,
  onRegistered,
}: RegisterNodeModalProps) {
  const [nodeId, setNodeId] = useState("");
  const [url, setUrl] = useState("");
  const [status, setStatus] = useState<NodeStatus>("active");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<{
    message: string;
    httpStatus?: number;
    requestId?: string | null;
  } | null>(null);

  useEffect(() => {
    if (!open) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key === "Escape" && !submitting) {
        onClose();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [open, submitting, onClose]);

  if (!open) return null;

  async function handleSubmit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(null);
    setSubmitting(true);

    try {
      const created = await registerNode({
        id: nodeId.trim(),
        url: url.trim(),
        status,
      });
      setNodeId("");
      setUrl("");
      setStatus("active");
      onRegistered(created);
      onClose();
    } catch (err) {
      if (err instanceof ApiError) {
        setError({
          message: err.detail,
          httpStatus: err.status,
          requestId: err.requestId,
        });
      } else {
        setError({ message: "Unexpected error registering storage node." });
      }
    } finally {
      setSubmitting(false);
    }
  }

  function handleClose() {
    if (submitting) return;
    setError(null);
    onClose();
  }

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 p-4 backdrop-blur-[2px]"
      onClick={handleClose}
    >
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby="register-node-title"
        className="w-full max-w-md rounded-xl border border-[#243654] bg-[#0c1424] p-5 shadow-2xl shadow-black/60"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-start justify-between gap-3">
          <div className="flex items-center gap-2.5">
            <div className="flex h-8 w-8 items-center justify-center rounded-lg border border-blue-500/30 bg-blue-500/10 text-blue-400">
              <Server className="h-4 w-4" aria-hidden="true" />
            </div>
            <div>
              <h2
                id="register-node-title"
                className="text-base font-semibold text-slate-100"
              >
                Register storage node
              </h2>
              <p className="text-xs text-slate-400">
                Calls <code className="font-mono text-slate-300">POST /nodes</code>
              </p>
            </div>
          </div>
          <button
            type="button"
            disabled={submitting}
            onClick={handleClose}
            aria-label="Close modal"
            className="rounded-md p-1 text-slate-400 hover:bg-slate-800 hover:text-slate-200 disabled:opacity-50"
          >
            <X className="h-4 w-4" aria-hidden="true" />
          </button>
        </div>

        <form onSubmit={handleSubmit} className="mt-5 space-y-4">
          <div>
            <label
              htmlFor="node-id-input"
              className="block text-xs font-medium text-slate-300"
            >
              Node ID <span className="text-rose-400">*</span>
            </label>
            <input
              id="node-id-input"
              type="text"
              required
              autoFocus
              value={nodeId}
              onChange={(e) => setNodeId(e.target.value)}
              placeholder="node-3"
              className="mt-1.5 w-full rounded-md border border-[#243654] bg-[#080f1c] px-3 py-2 font-mono text-sm text-slate-100 placeholder:text-slate-600 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500/60"
            />
            <p className="mt-1 text-[11px] text-slate-500">
              1–64 characters: letters, digits, <code>_</code> or <code>-</code>.
            </p>
          </div>

          <div>
            <label
              htmlFor="node-url-input"
              className="block text-xs font-medium text-slate-300"
            >
              Base URL <span className="text-rose-400">*</span>
            </label>
            <input
              id="node-url-input"
              type="url"
              required
              value={url}
              onChange={(e) => setUrl(e.target.value)}
              placeholder="http://storage-node-3:9003"
              className="mt-1.5 w-full rounded-md border border-[#243654] bg-[#080f1c] px-3 py-2 font-mono text-sm text-slate-100 placeholder:text-slate-600 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500/60"
            />
            <p className="mt-1 text-[11px] text-slate-500">
              Must be an <code className="font-mono">http</code> or{" "}
              <code className="font-mono">https</code> origin without path, query, or
              credentials.
            </p>
          </div>

          <div>
            <label
              htmlFor="node-status-select"
              className="block text-xs font-medium text-slate-300"
            >
              Initial status
            </label>
            <select
              id="node-status-select"
              value={status}
              onChange={(e) => setStatus(e.target.value as NodeStatus)}
              className="mt-1.5 w-full rounded-md border border-[#243654] bg-[#080f1c] px-3 py-2 text-sm text-slate-100 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500/60"
            >
              <option value="active">active</option>
              <option value="inactive">inactive</option>
            </select>
          </div>

          {error && (
            <div
              role="alert"
              className="rounded-lg border border-rose-500/30 bg-rose-950/35 px-3 py-2.5 text-xs text-rose-200"
            >
              <div className="flex flex-wrap items-center gap-2 font-medium">
                <span>{error.message}</span>
                {typeof error.httpStatus === "number" && error.httpStatus > 0 && (
                  <span className="rounded bg-rose-500/20 px-1.5 py-0.5 font-mono text-[10px]">
                    HTTP {error.httpStatus}
                  </span>
                )}
              </div>
              {error.requestId && (
                <p className="mt-1 font-mono text-[11px] text-rose-300/80">
                  Request ID: {error.requestId}
                </p>
              )}
            </div>
          )}

          <div className="flex items-center justify-end gap-2.5 pt-2">
            <button
              type="button"
              disabled={submitting}
              onClick={handleClose}
              className="rounded-md border border-[#243654] bg-[#101b30] px-3.5 py-2 text-xs font-medium text-slate-200 transition-colors hover:bg-[#172642] disabled:opacity-50"
            >
              Cancel
            </button>
            <button
              type="submit"
              disabled={submitting}
              className="inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3.5 py-2 text-xs font-medium text-white transition-colors hover:bg-blue-500 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-blue-400/60 disabled:opacity-60"
            >
              {submitting && (
                <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
              )}
              Register node
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
