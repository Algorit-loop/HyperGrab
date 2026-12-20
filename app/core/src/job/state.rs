use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Job states (spec §5). State and reason are stored separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobState {
    Queued,
    Analyzing,
    Downloading,
    Retrying,
    WaitingForNetwork,
    Paused,
    Interrupted,
    ActionRequired,
    Failed,
    Verifying,
    Finalizing,
    Completed,
    CancelledKeep,
    CancelledDelete,
}

use JobState::*;

impl JobState {
    pub const ALL: [JobState; 14] = [
        Queued,
        Analyzing,
        Downloading,
        Retrying,
        WaitingForNetwork,
        Paused,
        Interrupted,
        ActionRequired,
        Failed,
        Verifying,
        Finalizing,
        Completed,
        CancelledKeep,
        CancelledDelete,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Queued => "QUEUED",
            Analyzing => "ANALYZING",
            Downloading => "DOWNLOADING",
            Retrying => "RETRYING",
            WaitingForNetwork => "WAITING_FOR_NETWORK",
            Paused => "PAUSED",
            Interrupted => "INTERRUPTED",
            ActionRequired => "ACTION_REQUIRED",
            Failed => "FAILED",
            Verifying => "VERIFYING",
            Finalizing => "FINALIZING",
            Completed => "COMPLETED",
            CancelledKeep => "CANCELLED_KEEP",
            CancelledDelete => "CANCELLED_DELETE",
        }
    }

    /// A transfer task exists and holds a queue slot.
    pub fn has_transfer(self) -> bool {
        matches!(self, Analyzing | Downloading | Retrying | Verifying | Finalizing)
    }

    /// Holds one of the active-job slots (spec §4.3: verifying/finalizing keep the slot).
    pub fn holds_slot(self) -> bool {
        self.has_transfer()
    }

    /// No further download work possible on this job record.
    pub fn is_terminal(self) -> bool {
        matches!(self, Completed | CancelledDelete)
    }

    /// Stopped, waiting for an explicit user action (Resume/Restart/...).
    pub fn is_resumable(self) -> bool {
        matches!(self, Paused | Interrupted | Failed | ActionRequired | CancelledKeep)
    }

    /// States that never move without a user command (R03, R06).
    pub fn is_user_gated(self) -> bool {
        self.is_resumable() || self.is_terminal()
    }

    /// Allowed transitions (spec §5 table + "transitions chung").
    pub fn can_transition_to(self, to: JobState) -> bool {
        if self == to {
            return false;
        }
        // Cancel is allowed from any non-terminal state (dialog decides keep/delete);
        // FINALIZING defers destructive commands to after the commit point.
        if matches!(to, CancelledKeep | CancelledDelete) {
            return match self {
                Completed | CancelledDelete | Finalizing => false,
                CancelledKeep => to == CancelledDelete,
                _ => true,
            };
        }
        // Startup reconciliation / storage checks can require user action anywhere
        // except terminal states.
        if to == ActionRequired && !self.is_terminal() && self != CancelledKeep {
            return true;
        }
        match self {
            Queued => matches!(to, Analyzing | Paused | Failed | Interrupted),
            Analyzing => matches!(
                to,
                Downloading | Retrying | Failed | WaitingForNetwork | Paused | Interrupted | Verifying
            ),
            Downloading => matches!(to, Retrying | WaitingForNetwork | Paused | Verifying | Failed | Interrupted),
            Retrying => matches!(to, Queued | Analyzing | Downloading | WaitingForNetwork | Paused | Failed | Interrupted),
            WaitingForNetwork => matches!(to, Paused | Interrupted),
            Paused | Interrupted | Failed => matches!(to, Queued),
            ActionRequired => matches!(to, Queued | Paused),
            Verifying => matches!(to, Finalizing | Failed | Paused | Interrupted),
            Finalizing => matches!(to, Completed | Failed | Interrupted),
            CancelledKeep => matches!(to, Queued),
            Completed | CancelledDelete => false,
        }
    }
}

impl fmt::Display for JobState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for JobState {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        JobState::ALL.iter().copied().find(|st| st.as_str() == s).ok_or_else(|| format!("unknown state {s}"))
    }
}

/// Why a job is in its state (separate from state, spec §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReasonCode {
    None,
    UserPaused,
    UserResumed,
    UserCancelled,
    UserRestarted,
    NetworkLost,
    NetworkRecovered,
    NetworkTimeout,
    AppExit,
    AppRestart,
    CrashRecovered,
    ResumeNotSupported,
    ResourceChanged,
    IdentityUnknown,
    AuthRequired,
    ResourceUnavailable,
    RangeNotSatisfiable,
    RateLimited,
    ServerError,
    NetworkError,
    Timeout,
    RetryExhausted,
    TlsError,
    RedirectLoop,
    RedirectBlocked,
    UnsupportedProtocol,
    ProtocolError,
    DiskFull,
    StorageError,
    PermissionDenied,
    PartialMissing,
    PartialModified,
    ChecksumMismatch,
    DeleteFailed,
    FinalFileMissing,
    VerifiedChecksum,
    NoExternalChecksum,
}

impl ReasonCode {
    pub fn as_str(self) -> &'static str {
        use ReasonCode::*;
        match self {
            None => "NONE",
            UserPaused => "USER_PAUSED",
            UserResumed => "USER_RESUMED",
            UserCancelled => "USER_CANCELLED",
            UserRestarted => "USER_RESTARTED",
            NetworkLost => "NETWORK_LOST",
            NetworkRecovered => "NETWORK_RECOVERED",
            NetworkTimeout => "NETWORK_TIMEOUT",
            AppExit => "APP_EXIT",
            AppRestart => "APP_RESTART",
            CrashRecovered => "CRASH_RECOVERED",
            ResumeNotSupported => "RESUME_NOT_SUPPORTED",
            ResourceChanged => "RESOURCE_CHANGED",
            IdentityUnknown => "IDENTITY_UNKNOWN",
            AuthRequired => "AUTH_REQUIRED",
            ResourceUnavailable => "RESOURCE_UNAVAILABLE",
            RangeNotSatisfiable => "RANGE_NOT_SATISFIABLE",
            RateLimited => "RATE_LIMITED",
            ServerError => "SERVER_ERROR",
            NetworkError => "NETWORK_ERROR",
            Timeout => "TIMEOUT",
            RetryExhausted => "RETRY_EXHAUSTED",
            TlsError => "TLS_ERROR",
            RedirectLoop => "REDIRECT_LOOP",
            RedirectBlocked => "REDIRECT_BLOCKED",
            UnsupportedProtocol => "UNSUPPORTED_PROTOCOL",
            ProtocolError => "PROTOCOL_ERROR",
            DiskFull => "DISK_FULL",
            StorageError => "STORAGE_ERROR",
            PermissionDenied => "PERMISSION_DENIED",
            PartialMissing => "PARTIAL_MISSING",
            PartialModified => "PARTIAL_MODIFIED",
            ChecksumMismatch => "CHECKSUM_MISMATCH",
            DeleteFailed => "DELETE_FAILED",
            FinalFileMissing => "FINAL_FILE_MISSING",
            VerifiedChecksum => "VERIFIED_CHECKSUM",
            NoExternalChecksum => "NO_EXTERNAL_CHECKSUM",
        }
    }

    pub const ALL: [ReasonCode; 37] = {
        use ReasonCode::*;
        [
            None, UserPaused, UserResumed, UserCancelled, UserRestarted, NetworkLost, NetworkRecovered,
            NetworkTimeout, AppExit, AppRestart, CrashRecovered, ResumeNotSupported, ResourceChanged,
            IdentityUnknown, AuthRequired, ResourceUnavailable, RangeNotSatisfiable, RateLimited, ServerError,
            NetworkError, Timeout, RetryExhausted, TlsError, RedirectLoop, RedirectBlocked, UnsupportedProtocol,
            ProtocolError, DiskFull, StorageError, PermissionDenied, PartialMissing, PartialModified,
            ChecksumMismatch, DeleteFailed, FinalFileMissing, VerifiedChecksum, NoExternalChecksum,
        ]
    };
}

impl fmt::Display for ReasonCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ReasonCode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        ReasonCode::ALL.iter().copied().find(|r| r.as_str() == s).ok_or_else(|| format!("unknown reason {s}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn string_roundtrip() {
        for s in JobState::ALL {
            assert_eq!(s.as_str().parse::<JobState>().unwrap(), s);
        }
        for r in ReasonCode::ALL {
            assert_eq!(r.as_str().parse::<ReasonCode>().unwrap(), r);
        }
    }

    #[test]
    fn main_flow_from_spec_diagram() {
        let flow = [
            (Queued, Analyzing),
            (Analyzing, Downloading),
            (Downloading, Retrying),
            (Retrying, Downloading),
            (Downloading, WaitingForNetwork),
            (Retrying, WaitingForNetwork),
            (WaitingForNetwork, Paused),
            (WaitingForNetwork, Interrupted),
            (Downloading, Paused),
            (Paused, Queued),
            (Interrupted, Queued),
            (Downloading, Verifying),
            (Verifying, Finalizing),
            (Finalizing, Completed),
            (Downloading, Failed),
            (Failed, Queued),
            (Analyzing, ActionRequired),
            (ActionRequired, Queued),
        ];
        for (a, b) in flow {
            assert!(a.can_transition_to(b), "{a} -> {b} must be allowed");
        }
    }

    #[test]
    fn forbidden_transitions() {
        // R03/R06: nothing auto-resumes; WAITING never goes back to DOWNLOADING.
        assert!(!WaitingForNetwork.can_transition_to(Downloading));
        assert!(!WaitingForNetwork.can_transition_to(Queued));
        assert!(!Paused.can_transition_to(Downloading));
        assert!(!Interrupted.can_transition_to(Analyzing));
        // COMPLETED is terminal: pause/cancel cannot touch the published file.
        for s in JobState::ALL {
            assert!(!Completed.can_transition_to(s));
            assert!(!CancelledDelete.can_transition_to(s));
        }
        // FINALIZING defers cancel.
        assert!(!Finalizing.can_transition_to(CancelledDelete));
        assert!(!Finalizing.can_transition_to(Paused));
        // Can't publish without verifying.
        assert!(!Downloading.can_transition_to(Completed));
        assert!(!Downloading.can_transition_to(Finalizing));
    }

    #[test]
    fn cancel_from_any_live_state() {
        for s in JobState::ALL {
            let expect = !matches!(s, Completed | CancelledDelete | Finalizing | CancelledKeep);
            assert_eq!(s.can_transition_to(CancelledKeep), expect, "{s}");
        }
        assert!(CancelledKeep.can_transition_to(CancelledDelete));
        assert!(CancelledKeep.can_transition_to(Queued), "restore keep");
    }

    #[test]
    fn slot_and_gating() {
        assert!(Verifying.holds_slot() && Finalizing.holds_slot());
        assert!(!Paused.holds_slot() && !WaitingForNetwork.holds_slot() && !Queued.holds_slot());
        for s in [Paused, Interrupted, Failed, ActionRequired, CancelledKeep] {
            assert!(s.is_user_gated());
        }
    }
}
