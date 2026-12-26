export const DEFAULT_COORDINATOR_URL = "http://127.0.0.1:8000";

/**
 * Default coordinator MAX_FILE_SIZE limit (500 MiB).
 * The coordinator enforces the authoritative limit server-side (HTTP 413).
 */
export const DEFAULT_MAX_FILE_SIZE_BYTES = 500 * 1024 * 1024;

export function getCoordinatorUrl(): string {
  const raw = process.env.NEXT_PUBLIC_COORDINATOR_URL?.trim();
  const base = raw && raw.length > 0 ? raw : DEFAULT_COORDINATOR_URL;
  return base.replace(/\/+$/, "");
}

export function getFileDownloadUrl(fileId: string): string {
  return `${getCoordinatorUrl()}/files/${encodeURIComponent(fileId)}`;
}
