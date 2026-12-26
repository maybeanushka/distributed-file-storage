import { AlertTriangle, RefreshCw, X } from "lucide-react";
import { CopyButton } from "./CopyButton";

interface ErrorBannerProps {
  title?: string;
  message: string;
  status?: number;
  requestId?: string | null;
  onRetry?: () => void;
  onDismiss?: () => void;
}

export function ErrorBanner({
  title = "Request failed",
  message,
  status,
  requestId,
  onRetry,
  onDismiss,
}: ErrorBannerProps) {
  return (
    <div
      role="alert"
      className="flex flex-col gap-3 rounded-lg border border-rose-500/30 bg-rose-950/30 px-4 py-3 text-sm text-rose-100 sm:flex-row sm:items-start sm:justify-between"
    >
      <div className="flex items-start gap-2.5">
        <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0 text-rose-400" aria-hidden="true" />
        <div className="space-y-1">
          <div className="flex flex-wrap items-center gap-2">
            <span className="font-medium text-rose-200">{title}</span>
            {typeof status === "number" && status > 0 && (
              <span className="rounded border border-rose-500/30 bg-rose-500/15 px-1.5 py-0.5 font-mono text-[11px] font-medium text-rose-300 tabular-nums">
                HTTP {status}
              </span>
            )}
          </div>
          <p className="text-xs leading-relaxed text-rose-200/90">{message}</p>
          {requestId && (
            <div className="flex items-center gap-1 pt-0.5 text-[11px] text-rose-300/80">
              <span>Request ID:</span>
              <code className="rounded bg-rose-950/60 px-1.5 py-0.5 font-mono text-rose-200">
                {requestId}
              </code>
              <CopyButton value={requestId} label="Copy request ID" />
            </div>
          )}
        </div>
      </div>

      <div className="flex shrink-0 items-center gap-2 sm:pl-2">
        {onRetry && (
          <button
            type="button"
            onClick={onRetry}
            className="inline-flex items-center gap-1.5 rounded-md border border-rose-500/35 bg-rose-500/10 px-2.5 py-1 text-xs font-medium text-rose-100 transition-colors hover:bg-rose-500/20 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-rose-400/60"
          >
            <RefreshCw className="h-3 w-3" aria-hidden="true" />
            Retry
          </button>
        )}
        {onDismiss && (
          <button
            type="button"
            onClick={onDismiss}
            aria-label="Dismiss error"
            className="inline-flex h-7 w-7 items-center justify-center rounded-md text-rose-300/80 transition-colors hover:bg-rose-500/15 hover:text-rose-100"
          >
            <X className="h-4 w-4" aria-hidden="true" />
          </button>
        )}
      </div>
    </div>
  );
}
