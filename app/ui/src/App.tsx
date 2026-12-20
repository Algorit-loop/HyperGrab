import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api } from "./api";
import { ActiveModal, AppModals } from "./dialogs";
import {
  computeProgressPct,
  formatBytes,
  formatEta,
  formatSpeed,
  isExecutableFilename,
  reasonLabel,
  stateLabel,
} from "./format";
import { ClosingNotice, CreateJobInput, EventEnvelope, JobState, JobView, Snapshot } from "./types";

type FilterTab = "all" | "active" | "queued" | "attention" | "completed";

function badgeClass(state: JobState): string {
  switch (state) {
    case "DOWNLOADING":
    case "ANALYZING":
    case "VERIFYING":
    case "FINALIZING":
      return "badge badge-active";
    case "COMPLETED":
      return "badge badge-done";
    case "WAITING_FOR_NETWORK":
    case "RETRYING":
    case "PAUSED":
    case "INTERRUPTED":
      return "badge badge-warn";
    case "ACTION_REQUIRED":
    case "FAILED":
      return "badge badge-err";
    default:
      return "badge badge-neutral";
  }
}

export const App: React.FC = () => {
  const [snap, setSnap] = useState<Snapshot | null>(null);
  const [urlText, setUrlText] = useState("");
  const [targetDir, setTargetDir] = useState("");

  const [tab, setTab] = useState<FilterTab>("all");
  const [search, setSearch] = useState("");
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [showDiag, setShowDiag] = useState(false);
  const [modal, setModal] = useState<ActiveModal | null>(null);
  const [closing, setClosing] = useState<ClosingNotice | null>(null);
  const [errorBanner, setErrorBanner] = useState<string | null>(null);

  const lastSeqRef = useRef<number>(0);
  const progressQueueRef = useRef<Map<string, Partial<JobView>>>(new Map());

  const refreshSnapshot = useCallback(async () => {
    try {
      const s = await api.getSnapshot();
      lastSeqRef.current = s.seq;
      setSnap(s);
      setTargetDir((cur) => (cur ? cur : s.default_dir));
    } catch (e) {
      setErrorBanner(String(e));
    }
  }, []);

  // Initial snapshot + sequenced event stream + 250ms (4 Hz) progress batching (§8.2 / §2.4).
  useEffect(() => {
    refreshSnapshot();

    const flushTimer = window.setInterval(() => {
      if (progressQueueRef.current.size === 0) return;
      const updates = new Map(progressQueueRef.current);
      progressQueueRef.current.clear();
      setSnap((prev) => {
        if (!prev) return prev;
        return {
          ...prev,
          jobs: prev.jobs.map((j) => {
            const patch = updates.get(j.id);
            return patch ? { ...j, ...patch } : j;
          }),
        };
      });
    }, 250);

    const unlistenPromise = api.onEngineEvent((env: EventEnvelope) => {
      if (lastSeqRef.current > 0 && env.seq > lastSeqRef.current + 1) {
        // Sequence gap -> resync full snapshot first (§8).
        refreshSnapshot();
        return;
      }
      lastSeqRef.current = env.seq;
      const ev = env.event;
      if (ev.type === "progress_updated") {
        progressQueueRef.current.set(ev.job_id, {
          received: ev.received,
          written: ev.written,
          durable: ev.durable,
          total: ev.total,
          speed_bps: ev.speed_bps,
          eta_secs: ev.eta_secs,
          active_streams: ev.active_streams,
          protocol: ev.protocol ?? undefined,
        });
        return;
      }
      if (ev.type === "network_state_changed") {
        setSnap((prev) => (prev ? { ...prev, seq: env.seq, network_online: ev.online } : prev));
        return;
      }
      // State change / completion / action required / removal: fetch fresh authoritative view.
      refreshSnapshot();
    });

    const unlistenClosePromise = api.onClosing((notice) => {
      setClosing(notice);
    });

    return () => {
      window.clearInterval(flushTimer);
      unlistenPromise.then((u) => u());
      unlistenClosePromise.then((u) => u());
    };
  }, [refreshSnapshot]);

  // Live countdown refresh when any job is in 20s WAITING_FOR_NETWORK or long Retry-After wait.
  const hasCountdown = useMemo(
    () =>
      (snap?.jobs ?? []).some(
        (j) => j.state === "WAITING_FOR_NETWORK" || (j.state === "RETRYING" && j.retry_wait_remaining_ms != null)
      ),
    [snap]
  );

  useEffect(() => {
    if (!hasCountdown) return;
    const id = window.setInterval(() => {
      refreshSnapshot();
    }, 1000);
    return () => window.clearInterval(id);
  }, [hasCountdown, refreshSnapshot]);

  const submitUrls = async (lines: string[]) => {
    const dir = targetDir.trim() || snap?.default_dir || null;
    // Spec 1.3: no advanced add options in the UI (file name from the server, no
    // checksum, no headers). Credentials are asked only when the server answers
    // 401/403 (Auth / Update URL dialog).
    const toReq = (u: string): CreateJobInput => ({
      url: u,
      target_dir: dir,
      preferred_name: null,
      expected_sha256: null,
      auth: null,
    });
    try {
      if (lines.length === 1) {
        await api.createJob(toReq(lines[0]));
      } else {
        await api.createBatch(lines.map(toReq));
      }
      setUrlText("");
      await refreshSnapshot();
    } catch (e) {
      setErrorBanner(String(e));
    }
  };

  const handleDownloadClick = () => {
    const lines = urlText
      .split(/\r?\n/)
      .map((s) => s.trim())
      .filter((s) => s.length > 0);
    if (lines.length === 0) return;

    // Warn on duplicate URLs instead of silently merging (§4.1).
    const existing = new Set((snap?.jobs ?? []).filter((j) => j.state !== "CANCELLED_DELETE").map((j) => j.display_url));
    const dups = lines.filter((u) => existing.has(u.split("?")[0]) || existing.has(u));
    if (dups.length > 0) {
      setModal({
        kind: "duplicate_confirm",
        urls: dups,
        onConfirm: () => submitUrls(lines),
      });
      return;
    }
    submitUrls(lines);
  };

  const openResolutionModal = (j: JobView) => {
    if (j.reason === "AUTH_REQUIRED") {
      setModal({ kind: "auth_url", job: j });
    } else if (j.reason === "CHECKSUM_MISMATCH" || j.reason === "PARTIAL_MODIFIED" || j.reason === "PARTIAL_MISSING") {
      setModal({ kind: "integrity_error", job: j });
    } else if (j.reason === "DISK_FULL" || j.reason === "STORAGE_ERROR" || j.reason === "PERMISSION_DENIED") {
      setModal({ kind: "storage_error", job: j });
    } else if (
      j.reason === "RESUME_NOT_SUPPORTED" ||
      j.reason === "RESOURCE_CHANGED" ||
      j.reason === "IDENTITY_UNKNOWN" ||
      j.reason === "RANGE_NOT_SATISFIABLE"
    ) {
      setModal({ kind: "resume_unavailable", job: j });
    } else {
      setModal({ kind: "restart", job: j });
    }
  };

  const moveJobInQueue = async (jobId: string, delta: -1 | 1) => {
    if (!snap) return;
    const queuedIndices: number[] = [];
    snap.jobs.forEach((j, i) => {
      if (j.state === "QUEUED") queuedIndices.push(i);
    });
    const pos = queuedIndices.findIndex((i) => snap.jobs[i].id === jobId);
    const targetPos = pos + delta;
    if (pos < 0 || targetPos < 0 || targetPos >= queuedIndices.length) return;
    const ids = snap.jobs.map((j) => j.id);
    const a = queuedIndices[pos];
    const b = queuedIndices[targetPos];
    [ids[a], ids[b]] = [ids[b], ids[a]];
    try {
      await api.reorderQueue(ids);
      await refreshSnapshot();
    } catch (e) {
      setErrorBanner(String(e));
    }
  };

  const filteredJobs = useMemo(() => {
    const list = snap?.jobs ?? [];
    const q = search.trim().toLowerCase();
    return list.filter((j) => {
      if (q && !j.file_name.toLowerCase().includes(q) && !j.display_url.toLowerCase().includes(q)) {
        return false;
      }
      switch (tab) {
        case "active":
          return (
            j.state === "DOWNLOADING" ||
            j.state === "ANALYZING" ||
            j.state === "VERIFYING" ||
            j.state === "FINALIZING" ||
            j.state === "RETRYING" ||
            j.state === "WAITING_FOR_NETWORK"
          );
        case "queued":
          return j.state === "QUEUED" || j.state === "PAUSED" || j.state === "INTERRUPTED";
        case "attention":
          return j.state === "ACTION_REQUIRED" || j.state === "FAILED";
        case "completed":
          return j.state === "COMPLETED" || j.state === "CANCELLED_KEEP" || j.state === "CANCELLED_DELETE";
        default:
          return true;
      }
    });
  }, [snap, tab, search]);

  const totalSpeed = useMemo(
    () => (snap?.jobs ?? []).reduce((acc, j) => acc + (j.speed_bps ?? 0), 0),
    [snap]
  );

  const activeCount = useMemo(
    () =>
      (snap?.jobs ?? []).filter(
        (j) =>
          j.state === "ANALYZING" ||
          j.state === "DOWNLOADING" ||
          j.state === "VERIFYING" ||
          j.state === "FINALIZING" ||
          (j.state === "RETRYING" && j.retry_wait_remaining_ms == null)
      ).length,
    [snap]
  );

  const selectedJob = useMemo(
    () => (snap?.jobs ?? []).find((j) => j.id === selectedId) ?? null,
    [snap, selectedId]
  );

  return (
    <div className="app-shell">
      {/* Top Toolbar */}
      <header className="topbar">
        <div className="brand">
          <span>⚡ HyperGrab</span>
          <span className={`net-pill ${snap?.network_online !== false ? "net-online" : "net-offline"}`}>
            {snap?.network_online !== false ? "Trực tuyến" : "Mất mạng"}
          </span>
          <span className="stat-chip">
            Đang chạy:{" "}
            <strong>
              {activeCount} / {snap?.max_active ?? 1}
            </strong>
          </span>
          <span className="stat-chip">
            Tổng tốc độ: <strong>{formatSpeed(totalSpeed)}</strong>
            {snap && snap.speed_limit_bps > 0 ? ` (Trần ${formatSpeed(snap.speed_limit_bps)})` : ""}
          </span>
        </div>

        <div className="toolbar-actions">
          <button
            className="btn btn-sm"
            onClick={() => api.pauseAll().then(refreshSnapshot).catch((e) => setErrorBanner(String(e)))}
          >
            Tạm dừng tất cả
          </button>
          <button
            className="btn btn-sm"
            onClick={() => api.resumeAll().then(refreshSnapshot).catch((e) => setErrorBanner(String(e)))}
          >
            Tiếp tục tất cả
          </button>
          <button className="btn btn-sm" onClick={() => setShowDiag((v) => !v)}>
            {showDiag ? "Ẩn Chẩn đoán" : "Chẩn đoán (Diagnostics)"}
          </button>
          {snap && (
            <button className="btn btn-sm" onClick={() => setModal({ kind: "settings", snapshot: snap })}>
              ⚙ Cài đặt
            </button>
          )}
        </div>
      </header>

      {/* URL / Batch Paste Input Card */}
      <section className="add-card">
        {errorBanner && (
          <div className="toast-error">
            <span>{errorBanner}</span>
            <button className="btn btn-sm" onClick={() => setErrorBanner(null)}>
              ✕
            </button>
          </div>
        )}

        <div className="url-row">
          <textarea
            className="url-input"
            rows={urlText.includes("\n") ? 3 : 1}
            placeholder="Dán một hoặc nhiều URL (mỗi dòng 1 URL) để tải xuống..."
            value={urlText}
            onChange={(e) => setUrlText(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter" && !e.shiftKey && !urlText.includes("\n")) {
                e.preventDefault();
                handleDownloadClick();
              }
            }}
          />
          <button className="btn btn-primary" disabled={!urlText.trim()} onClick={handleDownloadClick}>
            Tải xuống
          </button>
        </div>

        <div className="dir-row">
          <div className="dir-picker">
            <span style={{ fontSize: 12, color: "var(--muted)", whiteSpace: "nowrap" }}>Lưu vào:</span>
            <input
              className="field-input"
              value={targetDir}
              onChange={(e) => setTargetDir(e.target.value)}
              placeholder="Thư mục lưu file..."
            />
            <button
              className="btn btn-sm"
              type="button"
              onClick={async () => {
                try {
                  const p = await api.pickFolder(targetDir || snap?.default_dir);
                  if (p) setTargetDir(p);
                } catch (e) {
                  setErrorBanner(String(e));
                }
              }}
            >
              Chọn thư mục...
            </button>
          </div>
        </div>

      </section>

      {/* Filter Tabs + Search */}
      <div className="filter-bar">
        <div className="tabs">
          {(
            [
              ["all", "Tất cả"],
              ["active", "Đang tải"],
              ["queued", "Hàng đợi / Tạm dừng"],
              ["attention", "Cần xử lý / Lỗi"],
              ["completed", "Lịch sử"],
            ] as [FilterTab, string][]
          ).map(([k, label]) => (
            <button key={k} className={`tab ${tab === k ? "active" : ""}`} onClick={() => setTab(k)}>
              {label}
            </button>
          ))}
        </div>
        <input
          className="field-input"
          style={{ maxWidth: 240 }}
          placeholder="Tìm theo tên file hoặc URL..."
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
      </div>

      {/* Main List + Optional Diagnostics Drawer */}
      <div className="main-area">
        <div className="job-list">
          {filteredJobs.length === 0 ? (
            <div className="empty-state">
              Chưa có tác vụ nào trong mục này. Dán URL ở trên và nhấn <strong>Tải xuống</strong>.
            </div>
          ) : (
            filteredJobs.map((j) => {
              const prog = computeProgressPct(j);
              const rLabel = reasonLabel(j.reason);
              const isDone = j.state === "COMPLETED";
              const isMissingFinal = isDone && j.final_exists === false;

              return (
                <div
                  key={j.id}
                  className={`job-card ${selectedId === j.id ? "selected" : ""}`}
                  onClick={() => setSelectedId(j.id)}
                >
                  <div className="job-header">
                    <div className="job-title-wrap">
                      <span className={badgeClass(j.state)}>{stateLabel(j.state)}</span>
                      <span className="job-name" title={`${j.file_name} — ${j.display_url}`}>
                        {j.file_name}
                      </span>
                      {j.protocol && <span className="badge badge-neutral">{j.protocol}</span>}
                      {j.active_streams > 1 && <span className="badge badge-active">{j.active_streams} luồng</span>}
                      {isDone && j.verification === "verified_checksum" && (
                        <span className="badge badge-verified">✓ Verified checksum</span>
                      )}
                      {isDone && j.verification === "transfer_complete_no_checksum" && (
                        <span className="badge badge-nocheck">Transfer complete (no external checksum)</span>
                      )}
                      {isMissingFinal && <span className="badge badge-err">File không tồn tại</span>}
                    </div>

                    <div className="job-controls" onClick={(e) => e.stopPropagation()}>
                      {(j.state === "DOWNLOADING" ||
                        j.state === "ANALYZING" ||
                        j.state === "QUEUED" ||
                        j.state === "WAITING_FOR_NETWORK" ||
                        j.state === "RETRYING") && (
                        <button
                          className="btn btn-sm"
                          onClick={() => api.pauseJob(j.id).then(refreshSnapshot).catch((e) => setErrorBanner(String(e)))}
                        >
                          Tạm dừng
                        </button>
                      )}

                      {(j.state === "PAUSED" ||
                        j.state === "INTERRUPTED" ||
                        (j.state === "QUEUED" && j.dispatch_hold) ||
                        j.state === "CANCELLED_KEEP") && (
                        <button
                          className="btn btn-sm btn-primary"
                          onClick={() =>
                            api.resumeJob(j.id).then(refreshSnapshot).catch((e) => setErrorBanner(String(e)))
                          }
                        >
                          {j.state === "CANCELLED_KEEP" ? "Khôi phục & Tải tiếp" : "Tiếp tục"}
                        </button>
                      )}

                      {(j.state === "ACTION_REQUIRED" || j.state === "FAILED") && (
                        <button className="btn btn-sm btn-primary" onClick={() => openResolutionModal(j)}>
                          Xử lý...
                        </button>
                      )}

                      {j.state === "QUEUED" && (
                        <>
                          <button className="btn btn-sm" title="Lên trên" onClick={() => moveJobInQueue(j.id, -1)}>
                            ↑
                          </button>
                          <button className="btn btn-sm" title="Xuống dưới" onClick={() => moveJobInQueue(j.id, 1)}>
                            ↓
                          </button>
                        </>
                      )}

                      {j.state !== "COMPLETED" && j.state !== "CANCELLED_DELETE" && j.state !== "FINALIZING" && (
                        <>
                          <button className="btn btn-sm" onClick={() => setModal({ kind: "restart", job: j })}>
                            Tải lại
                          </button>
                          <button
                            className="btn btn-sm btn-danger"
                            onClick={() => setModal({ kind: "cancel", job: j })}
                          >
                            Hủy
                          </button>
                        </>
                      )}

                      {isDone && !isMissingFinal && j.final_path && (
                        <>
                          <button
                            className="btn btn-sm"
                            onClick={() => {
                              if (isExecutableFilename(j.file_name)) {
                                setModal({ kind: "exe_safety", job: j });
                              } else {
                                api.openFile(j.id).catch((e) => setErrorBanner(String(e)));
                              }
                            }}
                          >
                            Mở file
                          </button>
                          <button
                            className="btn btn-sm"
                            onClick={() => api.openFolder(j.final_path!, true).catch((e) => setErrorBanner(String(e)))}
                          >
                            Mở thư mục
                          </button>
                        </>
                      )}

                      {(j.state === "COMPLETED" || j.state === "CANCELLED_KEEP" || j.state === "CANCELLED_DELETE") && (
                        <button
                          className="btn btn-sm"
                          title="Xóa khỏi lịch sử (không xóa file đã tải xong)"
                          onClick={() =>
                            api.removeHistory(j.id).then(refreshSnapshot).catch((e) => setErrorBanner(String(e)))
                          }
                        >
                          Xóa lịch sử
                        </button>
                      )}
                    </div>
                  </div>

                  {/* Progress Bar (durable + received, never 100% before COMPLETED) */}
                  <div className="progress-track">
                    {prog.indeterminate ? (
                      <div className="progress-durable progress-indeterminate" />
                    ) : (
                      <>
                        <div className="progress-received" style={{ width: `${prog.receivedPct}%` }} />
                        <div
                          className={`progress-durable ${isDone ? "progress-done" : ""}`}
                          style={{ width: `${prog.durablePct}%` }}
                        />
                      </>
                    )}
                  </div>

                  {/* Status / Countdown / Error Banners */}
                  {j.state === "WAITING_FOR_NETWORK" && (
                    <div className="reason-banner">
                      <span>
                        Mất kết nối mạng — đã lưu an toàn dữ liệu. Đang chờ mạng phục hồi:{" "}
                        <strong>{Math.ceil((j.network_wait_remaining_ms ?? 0) / 1000)}s</strong> (sau khi có mạng chỉ
                        Resume thủ công).
                      </span>
                    </div>
                  )}

                  {j.state === "RETRYING" && j.retry_wait_remaining_ms != null && (
                    <div className="reason-banner">
                      <span>
                        Server yêu cầu chờ Retry-After (đã nhường slot hàng đợi): còn{" "}
                        <strong>{Math.ceil(j.retry_wait_remaining_ms / 1000)}s</strong>.
                      </span>
                    </div>
                  )}

                  {(j.state === "ACTION_REQUIRED" || j.state === "FAILED") && (
                    <div className="reason-banner err">
                      <span>
                        <strong>{rLabel || j.reason}</strong>
                        {j.last_error ? ` — ${j.last_error}` : ""}
                      </span>
                      <button
                        className="btn btn-sm"
                        onClick={(e) => {
                          e.stopPropagation();
                          openResolutionModal(j);
                        }}
                      >
                        Mở hộp thoại xử lý
                      </button>
                    </div>
                  )}

                  <div className="job-meta">
                    <span>
                      Đã lưu bền vững: <strong>{formatBytes(j.durable)}</strong>
                      {j.received > j.durable ? ` (Đã nhận: ${formatBytes(j.received)})` : ""} /{" "}
                      <strong>{formatBytes(j.total)}</strong> ({prog.label})
                    </span>
                    <span>
                      Tốc độ: <strong>{formatSpeed(j.speed_bps)}</strong> · ETA:{" "}
                      <strong>{formatEta(j.eta_secs)}</strong>
                      {rLabel && j.state !== "ACTION_REQUIRED" && j.state !== "FAILED" && !isDone ? ` · ${rLabel}` : ""}
                    </span>
                  </div>
                </div>
              );
            })
          )}
        </div>

        {/* Advanced Diagnostics Side Panel (§9) */}
        {showDiag && (
          <aside className="diag-drawer">
            <div className="diag-title">
              <span>Chẩn đoán nâng cao</span>
              <button className="btn btn-sm" onClick={() => setShowDiag(false)}>
                ✕
              </button>
            </div>
            {!selectedJob ? (
              <p style={{ color: "var(--muted)", fontSize: 12.5 }}>
                Nhấp vào một tác vụ bất kỳ ở danh sách bên trái để xem thông số giao thức, số luồng, bộ đếm
                received/written/durable và mã trạng thái chi tiết.
              </p>
            ) : (
              <div className="diag-table">
                <span className="diag-key">Job ID</span>
                <span className="diag-val">{selectedJob.id}</span>

                <span className="diag-key">Generation</span>
                <span className="diag-val">{selectedJob.generation}</span>

                <span className="diag-key">State</span>
                <span className="diag-val">{selectedJob.state}</span>

                <span className="diag-key">Reason Code</span>
                <span className="diag-val">{selectedJob.reason}</span>

                <span className="diag-key">Protocol</span>
                <span className="diag-val">{selectedJob.protocol ?? "--"}</span>

                <span className="diag-key">Active Streams</span>
                <span className="diag-val">{selectedJob.active_streams}</span>

                <span className="diag-key">Goodput</span>
                <span className="diag-val">{formatSpeed(selectedJob.speed_bps)}</span>

                <span className="diag-key">Received</span>
                <span className="diag-val">{selectedJob.received.toLocaleString()} B</span>

                <span className="diag-key">Written (OS)</span>
                <span className="diag-val">{selectedJob.written.toLocaleString()} B</span>

                <span className="diag-key">Durable (DB)</span>
                <span className="diag-val">{selectedJob.durable.toLocaleString()} B</span>

                <span className="diag-key">Total Size</span>
                <span className="diag-val">
                  {selectedJob.total != null ? `${selectedJob.total.toLocaleString()} B` : "Unknown (EOF)"}
                </span>

                <span className="diag-key">Retry Count</span>
                <span className="diag-val">{selectedJob.retry_count}</span>

                <span className="diag-key">Dispatch Hold</span>
                <span className="diag-val">{selectedJob.dispatch_hold ? "Yes (manual Resume)" : "No"}</span>

                <span className="diag-key">URL (Redacted)</span>
                <span className="diag-val">{selectedJob.display_url}</span>

                <span className="diag-key">Target Dir</span>
                <span className="diag-val">{selectedJob.target_dir}</span>

                {selectedJob.staging_path && (
                  <>
                    <span className="diag-key">Staging (.part)</span>
                    <span className="diag-val">{selectedJob.staging_path}</span>
                  </>
                )}

                {selectedJob.final_path && (
                  <>
                    <span className="diag-key">Final Path</span>
                    <span className="diag-val">{selectedJob.final_path}</span>
                  </>
                )}

                {selectedJob.sha256 && (
                  <>
                    <span className="diag-key">SHA-256</span>
                    <span className="diag-val">{selectedJob.sha256}</span>
                  </>
                )}

                {snap && (
                  <>
                    <span className="diag-key">Buffer Budget</span>
                    <span className="diag-val">{formatBytes(snap.memory_budget_bytes)}</span>
                  </>
                )}
              </div>
            )}
          </aside>
        )}
      </div>

      {/* All Mandatory Dialogs & Settings */}
      <AppModals
        modal={modal}
        closing={closing}
        onClose={() => setModal(null)}
        onError={(m) => setErrorBanner(m)}
        onRefresh={refreshSnapshot}
      />
    </div>
  );
};
