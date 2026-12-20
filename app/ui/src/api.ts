import { invoke } from "@tauri-apps/api/core";
import { listen, UnlistenFn } from "@tauri-apps/api/event";
import {
  CancelMode,
  ClosingNotice,
  CreateJobInput,
  EventEnvelope,
  PreferencesPatch,
  Snapshot,
} from "./types";

export const api = {
  getSnapshot: (): Promise<Snapshot> => invoke("get_snapshot"),
  createJob: (req: CreateJobInput): Promise<string> => invoke("create_job", { req }),
  createBatch: (reqs: CreateJobInput[]): Promise<string[]> => invoke("create_batch", { reqs }),
  startJob: (id: string): Promise<void> => invoke("start_job", { id }),
  pauseJob: (id: string): Promise<void> => invoke("pause_job", { id }),
  resumeJob: (id: string): Promise<void> => invoke("resume_job", { id }),
  cancelJob: (id: string, mode: CancelMode): Promise<void> => invoke("cancel_job", { id, mode }),
  restartJob: (id: string, confirmed: boolean): Promise<void> => invoke("restart_job", { id, confirmed }),
  updateUrl: (id: string, url: string, authorization?: string, cookie?: string): Promise<void> =>
    invoke("update_url", { id, url, authorization: authorization || null, cookie: cookie || null }),
  reorderQueue: (order: string[]): Promise<void> => invoke("reorder_queue", { order }),
  pauseAll: (): Promise<void> => invoke("pause_all"),
  resumeAll: (): Promise<void> => invoke("resume_all"),
  removeHistory: (id: string): Promise<void> => invoke("remove_history", { id }),
  setPreferences: (patch: PreferencesPatch): Promise<void> => invoke("set_preferences", { patch }),
  pickFolder: (initial?: string): Promise<string | null> => invoke("pick_folder", { initial: initial || null }),
  openFile: (id: string): Promise<void> => invoke("open_completed_file", { id }),
  openFolder: (path: string, selectFile?: boolean): Promise<void> =>
    invoke("open_in_folder", { path, selectFile: Boolean(selectFile) }),
  forceExit: (): Promise<void> => invoke("force_exit"),

  onEngineEvent: (cb: (env: EventEnvelope) => void): Promise<UnlistenFn> =>
    listen<EventEnvelope>("hg://event", (e) => cb(e.payload)),

  onClosing: (cb: (notice: ClosingNotice) => void): Promise<UnlistenFn> =>
    listen<ClosingNotice>("hg://closing", (e) => cb(e.payload)),
};
