export type JobState =
  | "QUEUED"
  | "ANALYZING"
  | "DOWNLOADING"
  | "RETRYING"
  | "WAITING_FOR_NETWORK"
  | "PAUSED"
  | "INTERRUPTED"
  | "ACTION_REQUIRED"
  | "FAILED"
  | "VERIFYING"
  | "FINALIZING"
  | "COMPLETED"
  | "CANCELLED_KEEP"
  | "CANCELLED_DELETE";

export type ReasonCode =
  | "NONE"
  | "USER_PAUSED"
  | "USER_RESUMED"
  | "USER_CANCELLED"
  | "USER_RESTARTED"
  | "NETWORK_LOST"
  | "NETWORK_RECOVERED"
  | "NETWORK_TIMEOUT"
  | "APP_EXIT"
  | "APP_RESTART"
  | "CRASH_RECOVERED"
  | "RESUME_NOT_SUPPORTED"
  | "RESOURCE_CHANGED"
  | "IDENTITY_UNKNOWN"
  | "AUTH_REQUIRED"
  | "RESOURCE_UNAVAILABLE"
  | "RANGE_NOT_SATISFIABLE"
  | "RATE_LIMITED"
  | "SERVER_ERROR"
  | "NETWORK_ERROR"
  | "TIMEOUT"
  | "RETRY_EXHAUSTED"
  | "TLS_ERROR"
  | "REDIRECT_LOOP"
  | "REDIRECT_BLOCKED"
  | "UNSUPPORTED_PROTOCOL"
  | "PROTOCOL_ERROR"
  | "DISK_FULL"
  | "STORAGE_ERROR"
  | "PERMISSION_DENIED"
  | "PARTIAL_MISSING"
  | "PARTIAL_MODIFIED"
  | "CHECKSUM_MISMATCH"
  | "DELETE_FAILED"
  | "FINAL_FILE_MISSING"
  | "VERIFIED_CHECKSUM"
  | "NO_EXTERNAL_CHECKSUM";

export type VerifyLabel = "verified_checksum" | "transfer_complete_no_checksum";
export type CancelMode = "keep" | "delete";

export interface AuthInput {
  authorization?: string | null;
  cookie?: string | null;
}

export interface CreateJobInput {
  url: string;
  target_dir?: string | null;
  preferred_name?: string | null;
  auth?: AuthInput | null;
  expected_sha256?: string | null;
}

export interface PreferencesPatch {
  default_dir?: string | null;
  speed_limit?: number | null;
  notifications?: boolean | null;
}

export interface JobView {
  id: string;
  display_url: string;
  file_name: string;
  target_dir: string;
  state: JobState;
  reason: ReasonCode;
  generation: number;
  queue_order: number;
  dispatch_hold: boolean;
  total: number | null;
  durable: number;
  written: number;
  received: number;
  speed_bps: number | null;
  eta_secs: number | null;
  active_streams: number;
  staging_path: string | null;
  final_path: string | null;
  final_exists: boolean | null;
  verification: VerifyLabel | null;
  sha256: string | null;
  network_wait_remaining_ms: number | null;
  retry_wait_remaining_ms: number | null;
  last_error: string | null;
  retry_count: number;
  protocol: string | null;
}

export interface Snapshot {
  seq: number;
  network_online: boolean;
  max_active: number;
  default_dir: string;
  speed_limit_bps: number;
  notifications: boolean;
  memory_budget_bytes: number;
  jobs: JobView[];
}

export type EngineEvent =
  | { type: "job_state_changed"; job_id: string; state: JobState; reason: ReasonCode; generation: number }
  | {
      type: "progress_updated";
      job_id: string;
      received: number;
      written: number;
      durable: number;
      total: number | null;
      speed_bps: number | null;
      eta_secs: number | null;
      active_streams: number;
      protocol: string | null;
    }
  | { type: "network_state_changed"; online: boolean }
  | { type: "retry_scheduled"; job_id: string; attempt: number; delay_ms: number; reason: ReasonCode }
  | { type: "user_action_required"; job_id: string; reason: ReasonCode; message: string }
  | { type: "storage_error"; job_id: string; reason: ReasonCode; message: string }
  | { type: "job_completed"; job_id: string; path: string; verification: VerifyLabel; sha256: string | null }
  | { type: "job_removed"; job_id: string };

export interface EventEnvelope {
  seq: number;
  event: EngineEvent;
}

export interface ClosingNotice {
  phase: "saving" | "timeout";
  unflushed_jobs: string[];
}
