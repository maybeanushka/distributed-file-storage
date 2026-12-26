export type NodeStatus = "active" | "inactive";
export type NodeProbeState = "ready" | "unready" | "unavailable";

export interface HealthLiveResponse {
  service: string;
  status: "alive";
}

export interface HealthReadyChecks {
  database: "ok" | "unavailable";
  config: "ok" | "invalid";
}

export interface HealthReadyResponse {
  service: string;
  status: "ready" | "not_ready";
  checks: HealthReadyChecks;
}

export interface MetricsNodeCounts {
  active: number;
  inactive: number;
  total: number;
  status?: "unavailable";
}

export interface OperationMetrics {
  success: number;
  failure: number;
  total_duration_ms: number;
}

export interface UploadMetrics extends OperationMetrics {
  active: number;
}

export interface RepairMetrics {
  cycles: number;
  failures: number;
  total_duration_ms: number;
}

export interface StorageRequestMetrics {
  total: number;
  failures: number;
  total_duration_ms: number;
}

export interface MetricsResponse {
  service: string;
  nodes: MetricsNodeCounts;
  uploads: UploadMetrics;
  downloads: OperationMetrics;
  repair: RepairMetrics;
  storage_requests: StorageRequestMetrics;
}

export interface FileListItem {
  file_id: string;
  filename: string;
  size: number;
  node_id: string;
  uploaded_at: string | null;
}

export interface UploadedChunkSummary {
  chunk_index: number;
  chunk_size: number;
  replicas: number;
}

export interface UploadFileResponse {
  file_id: string;
  filename: string | null;
  size: number;
  chunk_size: number;
  total_chunks: number;
  replication_factor: number;
  chunks: UploadedChunkSummary[];
}

export interface DeleteFileResponse {
  file_id: string;
  status: "deleted";
  replicas_deleted: number;
}

export interface StorageNodeItem {
  node_id: string;
  url: string;
  status: NodeStatus;
}

export interface RegisterNodeRequest {
  id: string;
  url: string;
  status?: NodeStatus;
}

export interface DeregisterNodeResponse {
  node_id: string;
  status: "deregistered";
}

/** Raw shape returned by GET /nodes/health */
export interface NodeHealthProbeRawItem {
  node: string;
  status: NodeStatus;
  state: NodeProbeState;
}

/** Normalized client representation using node_id consistently */
export interface NodeHealthProbeItem {
  node_id: string;
  status: NodeStatus;
  state: NodeProbeState;
}

export interface UploadProgress {
  loaded: number;
  total: number;
  percent: number;
  phase: "uploading" | "processing";
}
