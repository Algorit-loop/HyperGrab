import { JobState, JobView, ReasonCode } from "./types";

export function formatBytes(b: number | null | undefined): string {
  if (b == null || !Number.isFinite(b)) return "Không rõ";
  if (b === 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let v = b;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return i === 0 ? `${Math.round(v)} B` : `${v.toFixed(v >= 100 ? 0 : 1)} ${units[i]}`;
}

export function formatSpeed(bps: number | null | undefined): string {
  if (bps == null || !Number.isFinite(bps) || bps <= 0) return "--";
  return `${formatBytes(bps)}/s`;
}

export function formatEta(secs: number | null | undefined): string {
  if (secs == null || !Number.isFinite(secs) || secs < 0) return "--";
  if (secs < 60) return `${Math.ceil(secs)}s`;
  const m = Math.floor(secs / 60);
  const s = Math.floor(secs % 60);
  if (m < 60) return `${m}m ${s}s`;
  const h = Math.floor(m / 60);
  const rm = m % 60;
  return `${h}h ${rm}m`;
}

/**
 * Spec §9: Never display 100% completion before verify/finalize (`COMPLETED`).
 */
export function computeProgressPct(job: JobView): {
  receivedPct: number;
  durablePct: number;
  indeterminate: boolean;
  label: string;
} {
  if (job.state === "COMPLETED") {
    return { receivedPct: 100, durablePct: 100, indeterminate: false, label: "100%" };
  }
  if (job.total == null || job.total <= 0) {
    return {
      receivedPct: 0,
      durablePct: 0,
      indeterminate: job.state === "DOWNLOADING" || job.state === "ANALYZING",
      label: formatBytes(job.received),
    };
  }
  const rawRec = (job.received / job.total) * 100;
  const rawDur = (job.durable / job.total) * 100;
  const receivedPct = Math.min(99.9, Math.max(0, rawRec));
  const durablePct = Math.min(99.9, Math.max(0, rawDur));
  const shown = receivedPct >= 99.9 ? "99.9%" : `${receivedPct.toFixed(1)}%`;
  return { receivedPct, durablePct, indeterminate: false, label: shown };
}

export function stateLabel(state: JobState): string {
  switch (state) {
    case "QUEUED":
      return "Trong hàng đợi";
    case "ANALYZING":
      return "Đang phân tích";
    case "DOWNLOADING":
      return "Đang tải";
    case "RETRYING":
      return "Đang thử lại";
    case "WAITING_FOR_NETWORK":
      return "Chờ mạng (20s)";
    case "PAUSED":
      return "Tạm dừng";
    case "INTERRUPTED":
      return "Gián đoạn";
    case "ACTION_REQUIRED":
      return "Cần xử lý";
    case "FAILED":
      return "Lỗi";
    case "VERIFYING":
      return "Đang kiểm tra";
    case "FINALIZING":
      return "Đang hoàn tất";
    case "COMPLETED":
      return "Hoàn thành";
    case "CANCELLED_KEEP":
      return "Đã hủy (giữ .part)";
    case "CANCELLED_DELETE":
      return "Đã hủy (đã xóa)";
  }
}

export function reasonLabel(reason: ReasonCode): string {
  switch (reason) {
    case "NONE":
      return "";
    case "USER_PAUSED":
      return "Người dùng tạm dừng";
    case "USER_RESUMED":
      return "Người dùng tiếp tục";
    case "USER_CANCELLED":
      return "Người dùng hủy";
    case "USER_RESTARTED":
      return "Tải lại từ đầu";
    case "NETWORK_LOST":
      return "Mất kết nối mạng";
    case "NETWORK_RECOVERED":
      return "Mạng đã có lại — bấm Tiếp tục";
    case "NETWORK_TIMEOUT":
      return "Quá 20s mất mạng — chờ Tiếp tục";
    case "APP_EXIT":
      return "Đã lưu khi thoát ứng dụng";
    case "APP_RESTART":
      return "Chờ tiếp tục từ phiên trước";
    case "CRASH_RECOVERED":
      return "Khôi phục an toàn sau sự cố thoát đột ngột";
    case "RESUME_NOT_SUPPORTED":
      return "Server không hỗ trợ tải tiếp (Resume)";
    case "RESOURCE_CHANGED":
      return "Nội dung file trên server đã thay đổi";
    case "IDENTITY_UNKNOWN":
      return "Không thể xác minh validator của file";
    case "AUTH_REQUIRED":
      return "Cần đăng nhập hoặc cập nhật URL mới (401/403)";
    case "RESOURCE_UNAVAILABLE":
      return "Không tìm thấy tài nguyên trên server (404/410)";
    case "RANGE_NOT_SATISFIABLE":
      return "Khoảng byte yêu cầu không hợp lệ (416)";
    case "RATE_LIMITED":
      return "Server giới hạn tốc độ (429 Retry-After)";
    case "SERVER_ERROR":
      return "Lỗi tạm thời từ server (5xx)";
    case "NETWORK_ERROR":
      return "Lỗi kết nối mạng";
    case "TIMEOUT":
      return "Quá thời gian phản hồi";
    case "RETRY_EXHAUSTED":
      return "Đã thử lại tối đa nhưng vẫn lỗi";
    case "TLS_ERROR":
      return "Chứng chỉ bảo mật TLS/HTTPS không hợp lệ";
    case "REDIRECT_LOOP":
      return "Vòng lặp chuyển hướng URL";
    case "REDIRECT_BLOCKED":
      return "Chặn chuyển hướng không an toàn";
    case "UNSUPPORTED_PROTOCOL":
      return "Giao thức chưa được hỗ trợ ở phiên bản này";
    case "PROTOCOL_ERROR":
      return "Phản hồi giao thức không hợp lệ";
    case "DISK_FULL":
      return "Ổ đĩa đầy — hãy giải phóng dung lượng";
    case "STORAGE_ERROR":
      return "Lỗi đọc/ghi thiết bị lưu trữ";
    case "PERMISSION_DENIED":
      return "Không có quyền ghi vào thư mục đích";
    case "PARTIAL_MISSING":
      return "Không tìm thấy file tải dở (.part)";
    case "PARTIAL_MODIFIED":
      return "File tải dở (.part) đã bị thay đổi bên ngoài";
    case "CHECKSUM_MISMATCH":
      return "Sai mã kiểm tra toàn vẹn SHA-256";
    case "DELETE_FAILED":
      return "Không thể xóa file tạm — đã giữ lại bản ghi";
    case "FINAL_FILE_MISSING":
      return "File hoàn thành đã bị di chuyển hoặc xóa";
    case "VERIFIED_CHECKSUM":
      return "Verified checksum";
    case "NO_EXTERNAL_CHECKSUM":
      return "Transfer complete (no external checksum)";
  }
}

const EXECUTABLE_EXTS = [
  ".exe",
  ".msi",
  ".bat",
  ".cmd",
  ".ps1",
  ".vbs",
  ".vbe",
  ".js",
  ".jse",
  ".wsf",
  ".wsh",
  ".scr",
  ".com",
  ".msc",
  ".hta",
  ".reg",
];

export function isExecutableFilename(name: string): boolean {
  const lower = name.trim().toLowerCase();
  return EXECUTABLE_EXTS.some((ext) => lower.endsWith(ext));
}
