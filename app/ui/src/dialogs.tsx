import React, { useEffect, useState } from "react";
import { api } from "./api";
import { formatBytes, reasonLabel } from "./format";
import { CancelMode, ClosingNotice, JobView, Snapshot } from "./types";

export type ActiveModal =
  | { kind: "cancel"; job: JobView }
  | { kind: "restart"; job: JobView }
  | { kind: "resume_unavailable"; job: JobView }
  | { kind: "auth_url"; job: JobView }
  | { kind: "storage_error"; job: JobView }
  | { kind: "integrity_error"; job: JobView }
  | { kind: "duplicate_confirm"; urls: string[]; onConfirm: () => void }
  | { kind: "exe_safety"; job: JobView }
  | { kind: "settings"; snapshot: Snapshot };

interface ModalProps {
  modal: ActiveModal | null;
  closing: ClosingNotice | null;
  onClose: () => void;
  onError: (msg: string) => void;
  onRefresh: () => void;
}

export const AppModals: React.FC<ModalProps> = ({ modal, closing, onClose, onError, onRefresh }) => {
  const [urlVal, setUrlVal] = useState("");
  const [authVal, setAuthVal] = useState("");
  const [cookieVal, setCookieVal] = useState("");
  const [busy, setBusy] = useState(false);

  // Settings local state
  const [prefDir, setPrefDir] = useState("");
  const [prefSpeedMib, setPrefSpeedMib] = useState("0");
  const [prefNotify, setPrefNotify] = useState(true);

  useEffect(() => {
    if (modal?.kind !== "settings") return;
    setPrefDir(modal.snapshot.default_dir);
    setPrefSpeedMib(
      modal.snapshot.speed_limit_bps > 0
        ? (modal.snapshot.speed_limit_bps / (1024 * 1024)).toFixed(2).replace(/\.?0+$/, "")
        : "0"
    );
    setPrefNotify(modal.snapshot.notifications);
  }, [modal]);

  // Dialog #8: Force Exit Warning when window X close is flushing or timed out (>10s)
  if (closing) {
    return (
      <div className="modal-backdrop">
        <div className="modal">
          <h3>
            {closing.phase === "timeout"
              ? "Cảnh báo thoát cưỡng bức (Quá 10 giây)"
              : "Đang lưu tiến trình an toàn..."}
          </h3>
          {closing.phase === "saving" ? (
            <p>
              HyperGrab đang dừng các luồng tải và ghi dữ liệu checkpoint xuống ổ đĩa trước khi thoát hoàn toàn
              (không chạy ngầm).
            </p>
          ) : (
            <p>
              Một số tác vụ ({closing.unflushed_jobs.length}) chưa hoàn tất ghi dữ liệu trong thời gian chờ 10 giây.
              Nếu <strong>Thoát ngay</strong>, các byte chưa kịp flush ở chu kỳ cuối có thể phải tải lại ở lần sau.
            </p>
          )}
          <div className="modal-actions">
            <button
              className="btn btn-danger"
              onClick={() => {
                api.forceExit().catch((e) => onError(String(e)));
              }}
            >
              Thoát ngay (Force Exit)
            </button>
          </div>
        </div>
      </div>
    );
  }

  if (!modal) return null;

  const run = async (fn: () => Promise<void>) => {
    setBusy(true);
    try {
      await fn();
      onClose();
      onRefresh();
    } catch (e) {
      onError(String(e));
    } finally {
      setBusy(false);
    }
  };

  // Dialog #1: Cancel (Keep / Delete / Back) — R04
  if (modal.kind === "cancel") {
    const j = modal.job;
    const doCancel = (mode: CancelMode) =>
      run(async () => {
        await api.cancelJob(j.id, mode);
      });
    return (
      <div className="modal-backdrop" onClick={onClose}>
        <div className="modal" onClick={(e) => e.stopPropagation()}>
          <h3>Hủy tác vụ tải xuống</h3>
          <p>
            Bạn muốn xử lý dữ liệu đã tải dở (<strong>{formatBytes(j.durable)}</strong>) của file{" "}
            <strong>{j.file_name}</strong> như thế nào?
          </p>
          <div className="modal-actions">
            <button className="btn" disabled={busy} onClick={onClose}>
              Quay lại
            </button>
            <button className="btn" disabled={busy} onClick={() => doCancel("keep")}>
              Giữ dữ liệu (.part)
            </button>
            <button className="btn btn-danger" disabled={busy} onClick={() => doCancel("delete")}>
              Xóa dữ liệu tải dở
            </button>
          </div>
        </div>
      </div>
    );
  }

  // Dialog #2: Restart Confirm
  if (modal.kind === "restart") {
    const j = modal.job;
    return (
      <div className="modal-backdrop" onClick={onClose}>
        <div className="modal" onClick={(e) => e.stopPropagation()}>
          <h3>Xác nhận tải lại từ đầu</h3>
          <p>
            Tải lại từ đầu sẽ xóa toàn bộ tiến trình hiện có (<strong>{formatBytes(j.durable)}</strong>) của{" "}
            <strong>{j.file_name}</strong> và tạo phiên tải mới. Bạn chắc chắn chứ?
          </p>
          <div className="modal-actions">
            <button className="btn" disabled={busy} onClick={onClose}>
              Quay lại
            </button>
            <button
              className="btn btn-danger"
              disabled={busy}
              onClick={() => run(() => api.restartJob(j.id, true))}
            >
              Xóa dữ liệu cũ & Tải lại
            </button>
          </div>
        </div>
      </div>
    );
  }

  // Dialog #3: Resume Not Available / Resource Changed (R08)
  if (modal.kind === "resume_unavailable") {
    const j = modal.job;
    return (
      <div className="modal-backdrop" onClick={onClose}>
        <div className="modal" onClick={(e) => e.stopPropagation()}>
          <h3>Không thể tiếp tục tải an toàn (Resume)</h3>
          <p>
            <strong>{j.file_name}</strong>: {reasonLabel(j.reason)}.
            <br />
            Để tránh ghép sai dữ liệu làm hỏng file, HyperGrab vẫn đang giữ nguyên file tải dở (
            <strong>{formatBytes(j.durable)}</strong>). Bạn có muốn tải lại từ đầu không?
          </p>
          {j.last_error && <p style={{ fontSize: 12 }}>Chi tiết: {j.last_error}</p>}
          <div className="modal-actions">
            <button className="btn" disabled={busy} onClick={onClose}>
              Giữ dữ liệu dở
            </button>
            <button
              className="btn btn-primary"
              disabled={busy}
              onClick={() => run(() => api.restartJob(j.id, true))}
            >
              Tải lại từ đầu (Restart)
            </button>
          </div>
        </div>
      </div>
    );
  }

  // Dialog #4: Auth / Update URL (401 / 403 / Expired signed URL)
  if (modal.kind === "auth_url") {
    const j = modal.job;
    return (
      <div className="modal-backdrop" onClick={onClose}>
        <div className="modal" onClick={(e) => e.stopPropagation()}>
          <h3>Cập nhật URL hoặc thông tin xác thực</h3>
          <p>
            Link tải của <strong>{j.file_name}</strong> yêu cầu xác thực hoặc đã hết hạn chữ ký (401/403). Dữ liệu dở (
            <strong>{formatBytes(j.durable)}</strong>) vẫn được giữ nguyên và sẽ được đối chiếu validator trước khi tải
            tiếp.
          </p>
          <div className="form-group">
            <label>URL mới (để trống nếu giữ nguyên URL hiện tại: {j.display_url})</label>
            <input
              className="field-input"
              placeholder="https://..."
              value={urlVal}
              onChange={(e) => setUrlVal(e.target.value)}
            />
          </div>
          <div className="form-group">
            <label>Header Authorization (tùy chọn, lưu vào Windows Credential Manager)</label>
            <input
              className="field-input"
              type="password"
              placeholder="Bearer ... hoặc Basic ..."
              value={authVal}
              onChange={(e) => setAuthVal(e.target.value)}
            />
          </div>
          <div className="form-group">
            <label>Cookie (tùy chọn, không bao giờ ghi vào log/DB)</label>
            <input
              className="field-input"
              type="password"
              placeholder="session=..."
              value={cookieVal}
              onChange={(e) => setCookieVal(e.target.value)}
            />
          </div>
          <div className="modal-actions">
            <button className="btn" disabled={busy} onClick={onClose}>
              Đóng
            </button>
            <button
              className="btn btn-primary"
              disabled={busy || (!urlVal.trim() && !authVal.trim() && !cookieVal.trim())}
              onClick={() =>
                run(async () => {
                  await api.updateUrl(j.id, urlVal.trim(), authVal.trim(), cookieVal.trim());
                  setUrlVal("");
                  setAuthVal("");
                  setCookieVal("");
                })
              }
            >
              Lưu & Chuẩn bị Tiếp tục
            </button>
          </div>
        </div>
      </div>
    );
  }

  // Dialog #5: Disk Full / Storage Error (R09)
  if (modal.kind === "storage_error") {
    const j = modal.job;
    return (
      <div className="modal-backdrop" onClick={onClose}>
        <div className="modal" onClick={(e) => e.stopPropagation()}>
          <h3>{j.reason === "DISK_FULL" ? "Ổ đĩa không đủ dung lượng trống" : "Lỗi ghi dữ liệu lưu trữ"}</h3>
          <p>
            Tác vụ <strong>{j.file_name}</strong> tại thư mục <code>{j.target_dir}</code> đã tạm dừng an toàn:{" "}
            <strong>{reasonLabel(j.reason)}</strong>.
          </p>
          {j.last_error && <p style={{ fontSize: 12 }}>Chi tiết hệ thống: {j.last_error}</p>}
          <p>
            File tải dở (<strong>{formatBytes(j.durable)}</strong>) được giữ nguyên vô hạn. Hãy giải phóng dung lượng
            hoặc kiểm tra ổ đĩa rồi bấm <strong>Tiếp tục</strong>.
          </p>
          <div className="modal-actions">
            <button className="btn" onClick={() => api.openFolder(j.target_dir, false).catch(() => {})}>
              Mở thư mục đích
            </button>
            <button className="btn" onClick={onClose}>
              Đóng
            </button>
            <button className="btn btn-primary" disabled={busy} onClick={() => run(() => api.resumeJob(j.id))}>
              Thử Tiếp tục (Resume)
            </button>
          </div>
        </div>
      </div>
    );
  }

  // Dialog #6: File Integrity / Partial Missing or Modified (R17 Chrome-like)
  if (modal.kind === "integrity_error") {
    const j = modal.job;
    const isMissing = j.reason === "PARTIAL_MISSING";
    return (
      <div className="modal-backdrop" onClick={onClose}>
        <div className="modal" onClick={(e) => e.stopPropagation()}>
          <h3>{isMissing ? "File tải dở không còn tồn tại" : "Lỗi toàn vẹn dữ liệu tải xuống"}</h3>
          <p>
            Tác vụ <strong>{j.file_name}</strong> đã dừng do:{" "}
            <strong>{reasonLabel(j.reason)}</strong>.
          </p>
          {j.last_error && <p style={{ fontSize: 12 }}>Chi tiết: {j.last_error}</p>}
          <p>
            {isMissing
              ? "File tải dở (.part) đã bị xóa hoặc di chuyển khỏi thư mục đích. Bạn có thể Tải lại từ đầu hoặc Đóng."
              : "File chưa được xuất bản thành file hoàn chỉnh và vẫn được giữ cách ly ở dạng .part."}
          </p>
          <div className="modal-actions">
            <button className="btn" disabled={busy} onClick={onClose}>
              Đóng
            </button>
            {/* ADR 0006: Restart hoặc Hủy. Hủy giữ .part (an toàn) nếu file còn; nếu đã mất thì không còn gì để giữ. */}
            <button
              className="btn"
              disabled={busy}
              onClick={() => run(() => api.cancelJob(j.id, isMissing ? "delete" : "keep"))}
            >
              Hủy tác vụ
            </button>
            <button
              className="btn btn-danger"
              disabled={busy}
              onClick={() => run(() => api.restartJob(j.id, true))}
            >
              Tải lại từ đầu (Restart)
            </button>
          </div>
        </div>
      </div>
    );
  }

  // Duplicate URL warning (§4.1)
  if (modal.kind === "duplicate_confirm") {
    return (
      <div className="modal-backdrop" onClick={onClose}>
        <div className="modal" onClick={(e) => e.stopPropagation()}>
          <h3>Cảnh báo trùng URL</h3>
          <p>
            Có <strong>{modal.urls.length}</strong> URL trùng với tác vụ đã có trong danh sách. HyperGrab không tự gộp
            chung tác vụ và sẽ tự động đặt tên hậu tố <code>(1), (2)...</code> để không ghi đè file cũ.
          </p>
          <div className="modal-actions">
            <button className="btn" onClick={onClose}>
              Hủy
            </button>
            <button
              className="btn btn-primary"
              onClick={() => {
                const fn = modal.onConfirm;
                onClose();
                fn();
              }}
            >
              Vẫn tạo tác vụ mới
            </button>
          </div>
        </div>
      </div>
    );
  }

  // Executable Safety Dialog (R24 / §9: never auto-execute downloaded binaries)
  if (modal.kind === "exe_safety") {
    const j = modal.job;
    return (
      <div className="modal-backdrop" onClick={onClose}>
        <div className="modal" onClick={(e) => e.stopPropagation()}>
          <h3>Bảo vệ an toàn file thực thi</h3>
          <p>
            <strong>{j.file_name}</strong> là tệp có khả năng thực thi mã trên Windows. Theo quy tắc an toàn (R24),
            HyperGrab không chạy trực tiếp file thực thi từ trình tải xuống. Bạn có thể mở thư mục chứa file để kiểm
            tra trước khi chạy.
          </p>
          <div className="modal-actions">
            <button className="btn" onClick={onClose}>
              Đóng
            </button>
            {j.final_path && (
              <button
                className="btn btn-primary"
                onClick={() => {
                  api.openFolder(j.final_path!, true).catch((e) => onError(String(e)));
                  onClose();
                }}
              >
                Hiện trong File Explorer
              </button>
            )}
          </div>
        </div>
      </div>
    );
  }

  // Settings Modal (§9)
  if (modal.kind === "settings") {
    return (
      <div className="modal-backdrop" onClick={onClose}>
        <div className="modal" onClick={(e) => e.stopPropagation()}>
          <h3>Cài đặt HyperGrab</h3>
          <div className="form-group">
            <label>Thư mục lưu mặc định</label>
            <div className="dir-picker">
              <input className="field-input" value={prefDir} onChange={(e) => setPrefDir(e.target.value)} />
              <button
                className="btn"
                type="button"
                onClick={async () => {
                  const p = await api.pickFolder(prefDir);
                  if (p) setPrefDir(p);
                }}
              >
                Chọn...
              </button>
            </div>
          </div>
          <p className="hint">Mỗi lần chỉ tải 1 file; các file khác chờ trong hàng đợi và tự chạy lần lượt.</p>
          <div className="form-group">
            <label>Giới hạn tốc độ toàn cục (MiB/s — nhập 0 để không giới hạn)</label>
            <input
              className="field-input"
              type="number"
              min={0}
              step="0.5"
              value={prefSpeedMib}
              onChange={(e) => setPrefSpeedMib(e.target.value)}
            />
          </div>
          <div className="form-group" style={{ flexDirection: "row", alignItems: "center", gap: 8 }}>
            <input
              id="chk-notify"
              type="checkbox"
              checked={prefNotify}
              onChange={(e) => setPrefNotify(e.target.checked)}
            />
            <label htmlFor="chk-notify" style={{ color: "var(--text)" }}>
              Thông báo khi hoàn tất / cần xử lý
            </label>
          </div>
          <p style={{ fontSize: 11.5 }}>
            Chế độ Local-first (R18/R22): Không thu thập telemetry, không tự khởi động cùng Windows, không chạy ngầm khi
            đóng cửa sổ, tự động điều phối chunk và số luồng song song.
          </p>
          <div className="modal-actions">
            <button className="btn" disabled={busy} onClick={onClose}>
              Hủy
            </button>
            <button
              className="btn btn-primary"
              disabled={busy}
              onClick={() =>
                run(async () => {
                  const mib = Math.max(0, parseFloat(prefSpeedMib) || 0);
                  const bps = Math.round(mib * 1024 * 1024);
                  await api.setPreferences({
                    default_dir: prefDir.trim() || null,
                    speed_limit: bps,
                    notifications: prefNotify,
                  });
                })
              }
            >
              Lưu cài đặt
            </button>
          </div>
        </div>
      </div>
    );
  }

  return null;
};
