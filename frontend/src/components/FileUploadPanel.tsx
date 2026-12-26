"use client";

import { useRef, useState } from "react";
import {
  CheckCircle2,
  FileUp,
  Loader2,
  UploadCloud,
  X,
} from "lucide-react";
import { ApiError, uploadFile } from "@/lib/api";
import { DEFAULT_MAX_FILE_SIZE_BYTES } from "@/lib/config";
import { formatBytes } from "@/lib/format";
import type { UploadFileResponse, UploadProgress } from "@/lib/types";
import { CopyButton } from "./CopyButton";
import { ErrorBanner } from "./ErrorBanner";

interface FileUploadPanelProps {
  onUploadSuccess: (result: UploadFileResponse) => void;
}

export function FileUploadPanel({ onUploadSuccess }: FileUploadPanelProps) {
  const inputRef = useRef<HTMLInputElement | null>(null);
  const abortRef = useRef<AbortController | null>(null);

  const [dragging, setDragging] = useState(false);
  const [selectedFile, setSelectedFile] = useState<File | null>(null);
  const [uploading, setUploading] = useState(false);
  const [progress, setProgress] = useState<UploadProgress | null>(null);
  const [error, setError] = useState<{
    message: string;
    status?: number;
    requestId?: string | null;
  } | null>(null);
  const [result, setResult] = useState<{
    data: UploadFileResponse;
    requestId: string | null;
  } | null>(null);

  function selectFile(file: File | null) {
    setError(null);
    setResult(null);
    setProgress(null);

    if (!file) {
      setSelectedFile(null);
      return;
    }

    if (file.size > DEFAULT_MAX_FILE_SIZE_BYTES) {
      setSelectedFile(null);
      setError({
        message: `File size (${formatBytes(file.size)}) exceeds the default coordinator upload limit of ${formatBytes(DEFAULT_MAX_FILE_SIZE_BYTES)}.`,
        status: 413,
      });
      return;
    }

    setSelectedFile(file);
  }

  async function handleUpload() {
    if (!selectedFile || uploading) return;

    const controller = new AbortController();
    abortRef.current = controller;
    setUploading(true);
    setError(null);
    setResult(null);
    setProgress({
      loaded: 0,
      total: selectedFile.size,
      percent: selectedFile.size === 0 ? 100 : 0,
      phase: selectedFile.size === 0 ? "processing" : "uploading",
    });

    try {
      const response = await uploadFile(selectedFile, {
        onProgress: setProgress,
        signal: controller.signal,
      });
      setResult({ data: response.result, requestId: response.requestId });
      setSelectedFile(null);
      if (inputRef.current) inputRef.current.value = "";
      onUploadSuccess(response.result);
    } catch (err) {
      if (err instanceof ApiError) {
        setError({
          message: err.detail,
          status: err.status,
          requestId: err.requestId,
        });
      } else {
        setError({
          message: "Unexpected error while uploading file.",
        });
      }
    } finally {
      abortRef.current = null;
      setUploading(false);
      setProgress(null);
    }
  }

  function handleCancel() {
    abortRef.current?.abort();
  }

  function handleDrop(event: React.DragEvent<HTMLDivElement>) {
    event.preventDefault();
    setDragging(false);
    if (uploading) return;
    const dropped = event.dataTransfer.files?.[0] ?? null;
    selectFile(dropped);
  }

  return (
    <section className="rounded-lg border border-[#1c2a42] bg-[#0c1424] p-5">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <h2 className="text-sm font-semibold text-slate-100">Upload file</h2>
          <p className="mt-0.5 text-xs text-slate-400">
            Streamed to the coordinator and replicated across active storage nodes
            (default max {formatBytes(DEFAULT_MAX_FILE_SIZE_BYTES)}).
          </p>
        </div>
      </div>

      <div
        onDragOver={(e) => {
          e.preventDefault();
          if (!uploading) setDragging(true);
        }}
        onDragLeave={() => setDragging(false)}
        onDrop={handleDrop}
        className={`mt-4 rounded-lg border border-dashed p-5 transition-colors ${
          dragging
            ? "border-blue-400 bg-blue-500/10"
            : "border-[#283c5e] bg-[#080f1c]/70"
        }`}
      >
        <input
          ref={inputRef}
          type="file"
          aria-label="Choose file to upload"
          disabled={uploading}
          onChange={(e) => selectFile(e.target.files?.[0] ?? null)}
          className="sr-only"
          id="dfs-file-input"
        />

        <div className="flex flex-col items-center justify-between gap-4 sm:flex-row">
          <div className="flex items-center gap-3 text-center sm:text-left">
            <div className="flex h-10 w-10 shrink-0 items-center justify-center rounded-lg border border-blue-500/25 bg-blue-500/10 text-blue-400">
              <UploadCloud className="h-5 w-5" aria-hidden="true" />
            </div>
            <div>
              {selectedFile ? (
                <>
                  <p className="max-w-xs truncate text-sm font-medium text-slate-100 sm:max-w-md">
                    {selectedFile.name}
                  </p>
                  <p className="font-mono text-xs text-slate-400 tabular-nums">
                    {formatBytes(selectedFile.size)}
                  </p>
                </>
              ) : (
                <>
                  <p className="text-sm font-medium text-slate-200">
                    Drag and drop a file here, or select from disk
                  </p>
                  <p className="text-xs text-slate-500">
                    Authoritative size limit is enforced server-side (HTTP 413).
                  </p>
                </>
              )}
            </div>
          </div>

          <div className="flex shrink-0 items-center gap-2">
            {!uploading && (
              <label
                htmlFor="dfs-file-input"
                className="cursor-pointer rounded-md border border-[#283c5e] bg-[#101b30] px-3 py-2 text-xs font-medium text-slate-200 transition-colors hover:bg-[#172642]"
              >
                {selectedFile ? "Change file" : "Browse file"}
              </label>
            )}
            {selectedFile && !uploading && (
              <button
                type="button"
                onClick={() => {
                  setSelectedFile(null);
                  if (inputRef.current) inputRef.current.value = "";
                }}
                aria-label="Clear selected file"
                className="rounded-md border border-[#243654] p-2 text-slate-400 transition-colors hover:bg-slate-800 hover:text-slate-200"
              >
                <X className="h-3.5 w-3.5" aria-hidden="true" />
              </button>
            )}
            {selectedFile && !uploading && (
              <button
                type="button"
                onClick={handleUpload}
                className="inline-flex items-center gap-1.5 rounded-md bg-blue-600 px-3.5 py-2 text-xs font-medium text-white transition-colors hover:bg-blue-500 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-blue-400/60"
              >
                <FileUp className="h-3.5 w-3.5" aria-hidden="true" />
                Upload
              </button>
            )}
            {uploading && (
              <button
                type="button"
                onClick={handleCancel}
                className="inline-flex items-center gap-1.5 rounded-md border border-rose-500/35 bg-rose-500/10 px-3 py-2 text-xs font-medium text-rose-200 transition-colors hover:bg-rose-500/20"
              >
                <X className="h-3.5 w-3.5" aria-hidden="true" />
                Cancel
              </button>
            )}
          </div>
        </div>

        {uploading && progress && (
          <div className="mt-4 space-y-2 border-t border-[#1c2a42] pt-3.5">
            <div className="flex items-center justify-between gap-2 text-xs">
              <span className="inline-flex items-center gap-1.5 text-blue-300">
                <Loader2 className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
                {progress.phase === "processing"
                  ? "Replicating across storage nodes & committing metadata…"
                  : "Sending file to coordinator…"}
              </span>
              <span className="font-mono text-slate-300 tabular-nums">
                {formatBytes(progress.loaded)} / {formatBytes(progress.total)} (
                {progress.percent}%)
              </span>
            </div>
            <div
              role="progressbar"
              aria-valuemin={0}
              aria-valuemax={100}
              aria-valuenow={progress.percent}
              className="h-1.5 w-full overflow-hidden rounded-full bg-[#162238]"
            >
              <div
                className={`h-full rounded-full transition-all duration-150 ${
                  progress.phase === "processing"
                    ? "w-full animate-pulse bg-blue-400"
                    : "bg-blue-500"
                }`}
                style={{ width: `${progress.percent}%` }}
              />
            </div>
          </div>
        )}
      </div>

      {error && (
        <div className="mt-4">
          <ErrorBanner
            title="Upload failed"
            message={error.message}
            status={error.status}
            requestId={error.requestId}
            onDismiss={() => setError(null)}
          />
        </div>
      )}

      {result && (
        <div className="mt-4 rounded-lg border border-emerald-500/25 bg-emerald-950/25 px-4 py-3 text-xs text-emerald-100">
          <div className="flex items-start justify-between gap-3">
            <div className="flex items-start gap-2.5">
              <CheckCircle2
                className="mt-0.5 h-4 w-4 shrink-0 text-emerald-400"
                aria-hidden="true"
              />
              <div className="space-y-1.5">
                <p className="font-medium text-emerald-200">
                  Uploaded{" "}
                  <span className="text-white">
                    {result.data.filename ?? "uploaded_file"}
                  </span>
                </p>
                <div className="flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-[11px] text-emerald-200/85 tabular-nums">
                  <span className="inline-flex items-center gap-1">
                    ID: {result.data.file_id}
                    <CopyButton value={result.data.file_id} label="Copy file ID" />
                  </span>
                  <span>Size: {formatBytes(result.data.size)}</span>
                  <span>
                    Chunks: {result.data.total_chunks} (
                    {formatBytes(result.data.chunk_size)} max)
                  </span>
                  <span>RF: {result.data.replication_factor}</span>
                </div>
                {result.data.chunks.length > 0 && (
                  <p className="text-[11px] text-emerald-300/75">
                    Verified replicas stored per chunk:{" "}
                    {result.data.chunks
                      .slice(0, 8)
                      .map((c) => `#${c.chunk_index}:${c.replicas}`)
                      .join(" · ")}
                    {result.data.chunks.length > 8
                      ? ` · +${result.data.chunks.length - 8} more`
                      : ""}
                  </p>
                )}
              </div>
            </div>
            <button
              type="button"
              onClick={() => setResult(null)}
              aria-label="Dismiss upload summary"
              className="rounded p-1 text-emerald-300/70 hover:bg-emerald-500/15 hover:text-emerald-100"
            >
              <X className="h-3.5 w-3.5" aria-hidden="true" />
            </button>
          </div>
        </div>
      )}
    </section>
  );
}
