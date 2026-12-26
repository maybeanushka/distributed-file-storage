"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import {
  AlertTriangle,
  CheckCircle2,
  Download,
  RefreshCw,
  Search,
  Trash2,
  X,
} from "lucide-react";
import { ApiError, deleteFile, listFiles } from "@/lib/api";
import { getFileDownloadUrl } from "@/lib/config";
import { formatBytes, formatTimestamp, truncateId } from "@/lib/format";
import type { DeleteFileResponse, FileListItem } from "@/lib/types";
import { ConfirmDialog } from "./ConfirmDialog";
import { CopyButton } from "./CopyButton";
import { ErrorBanner } from "./ErrorBanner";
import { FileUploadPanel } from "./FileUploadPanel";

type SortKey = "newest" | "oldest" | "name" | "size";

interface PendingRetryDelete {
  file_id: string;
  filename: string;
  detail: string;
  requestId: string | null;
}

export function FilesView() {
  const [files, setFiles] = useState<FileListItem[]>([]);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState<{
    message: string;
    status?: number;
    requestId?: string | null;
  } | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const [query, setQuery] = useState("");
  const [sortBy, setSortBy] = useState<SortKey>("newest");

  const [deleteTarget, setDeleteTarget] = useState<FileListItem | null>(null);
  const [deleting, setDeleting] = useState(false);
  const [deleteError, setDeleteError] = useState<{
    message: string;
    status?: number;
    requestId?: string | null;
  } | null>(null);

  const [pendingRetries, setPendingRetries] = useState<PendingRetryDelete[]>([]);
  const [retryingId, setRetryingId] = useState<string | null>(null);

  const loadFiles = useCallback(async (isManual: boolean) => {
    if (isManual) setRefreshing(true);
    setError(null);
    try {
      const data = await listFiles();
      setFiles(data);
    } catch (err) {
      if (err instanceof ApiError) {
        setError({
          message: err.detail,
          status: err.status,
          requestId: err.requestId,
        });
      } else {
        setError({ message: "Failed to load files from coordinator." });
      }
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, []);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      void loadFiles(false);
    }, 0);
    return () => window.clearTimeout(timer);
  }, [loadFiles]);

  const filteredFiles = useMemo(() => {
    const needle = query.trim().toLowerCase();
    const matched = needle
      ? files.filter(
          (f) =>
            f.filename.toLowerCase().includes(needle) ||
            f.file_id.toLowerCase().includes(needle) ||
            f.node_id.toLowerCase().includes(needle),
        )
      : files;

    return [...matched].sort((a, b) => {
      if (sortBy === "name") return a.filename.localeCompare(b.filename);
      if (sortBy === "size") return b.size - a.size;
      const ta = a.uploaded_at ? Date.parse(a.uploaded_at) : 0;
      const tb = b.uploaded_at ? Date.parse(b.uploaded_at) : 0;
      return sortBy === "oldest" ? ta - tb : tb - ta;
    });
  }, [files, query, sortBy]);

  const totalLogicalBytes = useMemo(
    () => files.reduce((sum, f) => sum + f.size, 0),
    [files],
  );

  async function confirmDelete() {
    if (!deleteTarget) return;
    setDeleting(true);
    setDeleteError(null);
    setNotice(null);

    try {
      const res: DeleteFileResponse = await deleteFile(deleteTarget.file_id);
      setNotice(
        `Deleted "${deleteTarget.filename}" (${res.replicas_deleted} replica${res.replicas_deleted === 1 ? "" : "s"} removed).`,
      );
      setDeleteTarget(null);
      await loadFiles(true);
    } catch (err) {
      if (err instanceof ApiError) {
        if (err.status === 502) {
          setPendingRetries((prev) => [
            ...prev.filter((item) => item.file_id !== deleteTarget.file_id),
            {
              file_id: deleteTarget.file_id,
              filename: deleteTarget.filename,
              detail: err.detail,
              requestId: err.requestId,
            },
          ]);
          setDeleteTarget(null);
          await loadFiles(true);
        } else {
          setDeleteError({
            message: err.detail,
            status: err.status,
            requestId: err.requestId,
          });
        }
      } else {
        setDeleteError({ message: "Unexpected error deleting file." });
      }
    } finally {
      setDeleting(false);
    }
  }

  async function retryPartialDelete(item: PendingRetryDelete) {
    setRetryingId(item.file_id);
    setError(null);
    setNotice(null);
    try {
      const res = await deleteFile(item.file_id);
      setPendingRetries((prev) =>
        prev.filter((entry) => entry.file_id !== item.file_id),
      );
      setNotice(
        `Completed deletion for "${item.filename}" (${res.replicas_deleted} remaining replica${res.replicas_deleted === 1 ? "" : "s"} removed).`,
      );
      await loadFiles(true);
    } catch (err) {
      if (err instanceof ApiError) {
        setError({
          message: `Retry delete failed for "${item.filename}": ${err.detail}`,
          status: err.status,
          requestId: err.requestId,
        });
      } else {
        setError({ message: "Unexpected error retrying file deletion." });
      }
    } finally {
      setRetryingId(null);
    }
  }

  return (
    <div className="space-y-6">
      {/* Header */}
      <div className="flex flex-col gap-3 border-b border-[#172338] pb-5 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-slate-100">
            Files
          </h1>
          <p className="mt-1 text-sm text-slate-400">
            Upload, stream-download, and safely delete replicated files.
          </p>
        </div>
        <button
          type="button"
          disabled={loading || refreshing}
          onClick={() => void loadFiles(true)}
          className="inline-flex items-center gap-1.5 self-start rounded-md border border-[#243654] bg-[#0c1424] px-3 py-1.5 text-xs font-medium text-slate-200 transition-colors hover:border-[#324a73] hover:bg-[#121e34] disabled:opacity-50 sm:self-auto"
        >
          <RefreshCw
            className={`h-3.5 w-3.5 ${refreshing ? "animate-spin" : ""}`}
            aria-hidden="true"
          />
          Refresh
        </button>
      </div>

      {/* Upload Panel */}
      <FileUploadPanel
        onUploadSuccess={() => {
          void loadFiles(true);
        }}
      />

      {/* Feedback */}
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
          title="File operation error"
          message={error.message}
          status={error.status}
          requestId={error.requestId}
          onRetry={() => void loadFiles(true)}
          onDismiss={() => setError(null)}
        />
      )}

      {/* Session-scoped incomplete deletion retries */}
      {pendingRetries.length > 0 && (
        <div className="space-y-2 rounded-lg border border-amber-500/30 bg-amber-950/20 p-4">
          <div className="flex items-start gap-2.5 text-xs text-amber-200">
            <AlertTriangle
              className="mt-0.5 h-4 w-4 shrink-0 text-amber-400"
              aria-hidden="true"
            />
            <div>
              <p className="font-semibold">
                Incomplete deletions (this browser session)
              </p>
              <p className="mt-0.5 text-amber-200/80">
                The coordinator marked these files as{" "}
                <code className="font-mono">deleting</code> because at least one
                storage replica could not be removed. They are hidden from{" "}
                <code className="font-mono">GET /files</code>; retry here before
                refreshing the page.
              </p>
            </div>
          </div>
          <div className="divide-y divide-amber-500/20 pt-1">
            {pendingRetries.map((item) => (
              <div
                key={item.file_id}
                className="flex flex-wrap items-center justify-between gap-2 py-2 text-xs"
              >
                <div className="min-w-0">
                  <p className="truncate font-medium text-amber-100">
                    {item.filename}
                  </p>
                  <p className="font-mono text-[11px] text-amber-300/80">
                    {item.file_id}
                  </p>
                </div>
                <button
                  type="button"
                  disabled={retryingId === item.file_id}
                  onClick={() => void retryPartialDelete(item)}
                  className="inline-flex items-center gap-1.5 rounded-md border border-amber-500/40 bg-amber-500/15 px-3 py-1.5 text-xs font-medium text-amber-100 hover:bg-amber-500/25 disabled:opacity-50"
                >
                  <RefreshCw
                    className={`h-3 w-3 ${retryingId === item.file_id ? "animate-spin" : ""}`}
                    aria-hidden="true"
                  />
                  Retry delete
                </button>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* File Table Card */}
      <section className="rounded-lg border border-[#1c2a42] bg-[#0c1424]">
        <div className="flex flex-col gap-3 border-b border-[#172338] px-5 py-4 sm:flex-row sm:items-center sm:justify-between">
          <div>
            <h2 className="text-sm font-semibold text-slate-100">
              Active files{" "}
              <span className="ml-1 font-mono text-xs font-normal text-slate-400 tabular-nums">
                ({files.length} · {formatBytes(totalLogicalBytes)} logical)
              </span>
            </h2>
            <p className="mt-0.5 text-xs text-slate-500">
              Downloads stream directly through the browser from{" "}
              <code className="font-mono text-slate-400">
                GET /files/{"{file_id}"}
              </code>
              . Chunk and replica details are not exposed by the backend yet.
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <div className="relative">
              <Search
                className="pointer-events-none absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-slate-500"
                aria-hidden="true"
              />
              <input
                type="search"
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder="Filter files…"
                aria-label="Filter files by name, ID, or node"
                className="w-44 rounded-md border border-[#243654] bg-[#080f1c] py-1.5 pl-8 pr-2.5 text-xs text-slate-100 placeholder:text-slate-500 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500/60 sm:w-52"
              />
            </div>

            <select
              value={sortBy}
              onChange={(e) => setSortBy(e.target.value as SortKey)}
              aria-label="Sort files"
              className="rounded-md border border-[#243654] bg-[#080f1c] px-2.5 py-1.5 text-xs text-slate-200 focus:border-blue-500 focus:outline-none focus:ring-1 focus:ring-blue-500/60"
            >
              <option value="newest">Newest first</option>
              <option value="oldest">Oldest first</option>
              <option value="name">Name (A–Z)</option>
              <option value="size">Largest first</option>
            </select>
          </div>
        </div>

        {loading ? (
          <div className="space-y-2 p-5">
            {[0, 1, 2, 3].map((i) => (
              <div
                key={i}
                className="h-11 animate-pulse rounded bg-[#080f1c]"
              />
            ))}
          </div>
        ) : filteredFiles.length === 0 ? (
          <div className="px-5 py-12 text-center">
            <p className="text-sm font-medium text-slate-300">
              {files.length === 0
                ? "No files stored"
                : "No files match your filter"}
            </p>
            <p className="mt-1 text-xs text-slate-500">
              {files.length === 0
                ? "Use the upload panel above to store your first replicated file."
                : "Try clearing or changing your search query."}
            </p>
          </div>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-[#172338] bg-[#080f1c]/70 text-[11px] uppercase tracking-wider text-slate-400">
                <tr>
                  <th className="px-5 py-2.5 font-medium">Filename</th>
                  <th className="px-4 py-2.5 font-medium">File ID</th>
                  <th className="px-4 py-2.5 font-medium">Size</th>
                  <th className="px-4 py-2.5 font-medium">Node ID</th>
                  <th className="px-4 py-2.5 font-medium">Uploaded</th>
                  <th className="px-5 py-2.5 text-right font-medium">
                    Actions
                  </th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[#172338]">
                {filteredFiles.map((file) => (
                  <tr
                    key={file.file_id}
                    className="transition-colors hover:bg-[#101b30]/70"
                  >
                    <td
                      className="max-w-[240px] truncate px-5 py-3 font-medium text-slate-100"
                      title={file.filename}
                    >
                      {file.filename}
                    </td>
                    <td className="whitespace-nowrap px-4 py-3">
                      <div className="inline-flex items-center gap-1 font-mono text-slate-400">
                        <span title={file.file_id}>
                          {truncateId(file.file_id)}
                        </span>
                        <CopyButton value={file.file_id} label="Copy file ID" />
                      </div>
                    </td>
                    <td className="whitespace-nowrap px-4 py-3 font-mono text-slate-300 tabular-nums">
                      {formatBytes(file.size)}
                    </td>
                    <td className="whitespace-nowrap px-4 py-3 font-mono text-slate-300">
                      {file.node_id}
                    </td>
                    <td
                      className="whitespace-nowrap px-4 py-3 font-mono text-slate-400"
                      title={file.uploaded_at ?? undefined}
                    >
                      {formatTimestamp(file.uploaded_at)}
                    </td>
                    <td className="whitespace-nowrap px-5 py-3 text-right">
                      <div className="inline-flex items-center gap-1.5">
                        <a
                          href={getFileDownloadUrl(file.file_id)}
                          download={file.filename}
                          className="inline-flex items-center gap-1 rounded border border-[#243654] bg-[#080f1c] px-2.5 py-1.5 text-[11px] font-medium text-slate-200 transition-colors hover:border-blue-500/40 hover:text-blue-200"
                        >
                          <Download className="h-3 w-3" aria-hidden="true" />
                          Download
                        </a>
                        <button
                          type="button"
                          onClick={() => {
                            setDeleteError(null);
                            setDeleteTarget(file);
                          }}
                          className="inline-flex items-center gap-1 rounded border border-rose-500/25 bg-rose-500/8 px-2.5 py-1.5 text-[11px] font-medium text-rose-300 transition-colors hover:border-rose-500/45 hover:bg-rose-500/15 hover:text-rose-200"
                        >
                          <Trash2 className="h-3 w-3" aria-hidden="true" />
                          Delete
                        </button>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <ConfirmDialog
        open={deleteTarget !== null}
        title="Delete file permanently?"
        description={
          deleteTarget
            ? `This will remove "${deleteTarget.filename}" (${formatBytes(deleteTarget.size)}) and all of its stored chunk replicas across storage nodes.`
            : ""
        }
        confirmLabel="Delete file"
        busy={deleting}
        danger
        error={deleteError}
        onConfirm={() => void confirmDelete()}
        onCancel={() => {
          if (deleting) return;
          setDeleteError(null);
          setDeleteTarget(null);
        }}
      />
    </div>
  );
}
