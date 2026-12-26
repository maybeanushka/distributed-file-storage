import { getCoordinatorUrl } from "./config";
import type {
  DeleteFileResponse,
  DeregisterNodeResponse,
  FileListItem,
  HealthLiveResponse,
  HealthReadyResponse,
  MetricsResponse,
  NodeHealthProbeItem,
  NodeHealthProbeRawItem,
  RegisterNodeRequest,
  StorageNodeItem,
  UploadFileResponse,
  UploadProgress,
} from "./types";

export class ApiError extends Error {
  readonly status: number;
  readonly detail: string;
  readonly requestId: string | null;
  readonly isNetworkError: boolean;

  constructor(
    detail: string,
    options: {
      status: number;
      requestId?: string | null;
      isNetworkError?: boolean;
    },
  ) {
    super(detail);
    this.name = "ApiError";
    this.status = options.status;
    this.detail = detail;
    this.requestId = options.requestId ?? null;
    this.isNetworkError = options.isNetworkError ?? false;
  }
}

interface ValidationErrorEntry {
  loc?: Array<string | number>;
  msg?: string;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function extractDetailFromBody(body: unknown, fallback: string): string {
  if (isRecord(body) && "detail" in body) {
    const detail = body.detail;
    if (typeof detail === "string" && detail.trim().length > 0) {
      return detail;
    }
    if (Array.isArray(detail)) {
      const messages = detail
        .map((entry) => {
          if (!isRecord(entry)) return null;
          const item = entry as ValidationErrorEntry;
          const field = Array.isArray(item.loc)
            ? item.loc.filter((part) => part !== "body").join(".")
            : "";
          const msg = typeof item.msg === "string" ? item.msg : "Invalid value";
          return field ? `${field}: ${msg}` : msg;
        })
        .filter((msg): msg is string => msg !== null);

      if (messages.length > 0) {
        return messages.join("; ");
      }
    }
  }
  return fallback;
}

function createClientRequestId(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `ui-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

async function parseJsonSafe(response: Response): Promise<unknown> {
  const text = await response.text();
  if (!text) return null;
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return null;
  }
}

async function requestJson<T>(
  path: string,
  init: RequestInit = {},
  options: { allowStatuses?: number[] } = {},
): Promise<{ data: T; status: number; requestId: string | null }> {
  const url = `${getCoordinatorUrl()}${path}`;
  const headers = new Headers(init.headers);
  const clientRequestId = createClientRequestId();
  if (!headers.has("X-Request-ID")) {
    headers.set("X-Request-ID", clientRequestId);
  }

  let response: Response;
  try {
    response = await fetch(url, {
      ...init,
      headers,
      cache: "no-store",
      credentials: "omit",
    });
  } catch (err) {
    if (err instanceof DOMException && err.name === "AbortError") {
      throw new ApiError("Request was cancelled", {
        status: 0,
        requestId: clientRequestId,
      });
    }
    throw new ApiError(
      `Unable to reach coordinator at ${getCoordinatorUrl()}. Check that the service is running and CORS allows this origin.`,
      {
        status: 0,
        requestId: clientRequestId,
        isNetworkError: true,
      },
    );
  }

  const responseRequestId = response.headers.get("X-Request-ID") ?? clientRequestId;
  const body = await parseJsonSafe(response);
  const allowed = options.allowStatuses?.includes(response.status) ?? false;

  if (!response.ok && !allowed) {
    const fallback = `Request failed with HTTP ${response.status}`;
    throw new ApiError(extractDetailFromBody(body, fallback), {
      status: response.status,
      requestId: responseRequestId,
    });
  }

  return {
    data: body as T,
    status: response.status,
    requestId: responseRequestId,
  };
}

export async function getHealthLive(): Promise<HealthLiveResponse> {
  const { data } = await requestJson<HealthLiveResponse>("/health/live");
  return data;
}

export async function getHealthReady(): Promise<{
  health: HealthReadyResponse;
  httpStatus: number;
  requestId: string | null;
}> {
  const { data, status, requestId } = await requestJson<HealthReadyResponse>(
    "/health/ready",
    {},
    { allowStatuses: [503] },
  );
  return { health: data, httpStatus: status, requestId };
}

export async function getMetrics(): Promise<MetricsResponse> {
  const { data } = await requestJson<MetricsResponse>("/metrics");
  return data;
}

export async function listFiles(): Promise<FileListItem[]> {
  const { data } = await requestJson<FileListItem[]>("/files");
  return data;
}

export async function deleteFile(fileId: string): Promise<DeleteFileResponse> {
  const { data } = await requestJson<DeleteFileResponse>(
    `/files/${encodeURIComponent(fileId)}`,
    { method: "DELETE" },
  );
  return data;
}

export async function listNodes(): Promise<StorageNodeItem[]> {
  const { data } = await requestJson<StorageNodeItem[]>("/nodes");
  return data;
}

/**
 * Actively probes every storage node's /health/ready endpoint and updates
 * node status in the coordinator database. Call only on explicit user action.
 */
export async function probeNodesHealth(): Promise<{
  nodes: NodeHealthProbeItem[];
  requestId: string | null;
}> {
  const { data, requestId } = await requestJson<NodeHealthProbeRawItem[]>("/nodes/health");
  return {
    nodes: data.map((item) => ({
      node_id: item.node,
      status: item.status,
      state: item.state,
    })),
    requestId,
  };
}

export async function registerNode(
  payload: RegisterNodeRequest,
): Promise<StorageNodeItem> {
  const { data } = await requestJson<StorageNodeItem>("/nodes", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  return data;
}

export async function deregisterNode(
  nodeId: string,
): Promise<DeregisterNodeResponse> {
  const { data } = await requestJson<DeregisterNodeResponse>(
    `/nodes/${encodeURIComponent(nodeId)}`,
    { method: "DELETE" },
  );
  return data;
}

export function uploadFile(
  file: File,
  options: {
    onProgress?: (progress: UploadProgress) => void;
    signal?: AbortSignal;
  } = {},
): Promise<{ result: UploadFileResponse; requestId: string | null }> {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    const url = `${getCoordinatorUrl()}/files`;
    const clientRequestId = createClientRequestId();

    const handleAbort = () => {
      xhr.abort();
    };

    if (options.signal?.aborted) {
      reject(
        new ApiError("Upload cancelled", {
          status: 0,
          requestId: clientRequestId,
        }),
      );
      return;
    }

    options.signal?.addEventListener("abort", handleAbort, { once: true });

    const cleanup = () => {
      options.signal?.removeEventListener("abort", handleAbort);
    };

    xhr.open("POST", url, true);
    xhr.setRequestHeader("X-Request-ID", clientRequestId);
    xhr.withCredentials = false;

    xhr.upload.onprogress = (event) => {
      if (!options.onProgress) return;
      const total = event.lengthComputable ? event.total : file.size;
      const percent = total > 0 ? Math.min(100, Math.round((event.loaded / total) * 100)) : 100;
      options.onProgress({
        loaded: event.loaded,
        total,
        percent,
        phase: percent >= 100 ? "processing" : "uploading",
      });
    };

    xhr.onload = () => {
      cleanup();
      const responseRequestId = xhr.getResponseHeader("X-Request-ID") ?? clientRequestId;
      let parsed: unknown = null;
      if (xhr.responseText) {
        try {
          parsed = JSON.parse(xhr.responseText) as unknown;
        } catch {
          parsed = null;
        }
      }

      if (xhr.status >= 200 && xhr.status < 300) {
        resolve({
          result: parsed as UploadFileResponse,
          requestId: responseRequestId,
        });
        return;
      }

      const fallback = `Upload failed with HTTP ${xhr.status}`;
      reject(
        new ApiError(extractDetailFromBody(parsed, fallback), {
          status: xhr.status,
          requestId: responseRequestId,
        }),
      );
    };

    xhr.onerror = () => {
      cleanup();
      reject(
        new ApiError(
          `Network error uploading to ${getCoordinatorUrl()}. Check that the coordinator is reachable and CORS allows this origin.`,
          {
            status: 0,
            requestId: clientRequestId,
            isNetworkError: true,
          },
        ),
      );
    };

    xhr.onabort = () => {
      cleanup();
      reject(
        new ApiError("Upload cancelled", {
          status: 0,
          requestId: clientRequestId,
        }),
      );
    };

    const formData = new FormData();
    formData.append("file", file, file.name);
    xhr.send(formData);
  });
}
