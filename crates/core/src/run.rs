use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RunId(pub String);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyRef {
    pub key: String,
    pub version: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TradingProfile {
    Paper,
    Live,
    Backtest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Queued,
    Configuring,
    Starting,
    Ready,
    Running,
    Degraded,
    StopRequested,
    Draining,
    Stopped,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid run state transition: {from:?} -> {to:?}")]
pub struct StateTransitionError {
    pub from: RunState,
    pub to: RunState,
}

impl RunState {
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Stopped | Self::Failed)
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Configuring => "configuring",
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Running => "running",
            Self::Degraded => "degraded",
            Self::StopRequested => "stop_requested",
            Self::Draining => "draining",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        }
    }

    #[must_use]
    pub fn parse_label(value: &str) -> Option<Self> {
        match value {
            "queued" => Some(Self::Queued),
            "configuring" => Some(Self::Configuring),
            "starting" => Some(Self::Starting),
            "ready" => Some(Self::Ready),
            "running" => Some(Self::Running),
            "degraded" => Some(Self::Degraded),
            "stop_requested" => Some(Self::StopRequested),
            "draining" => Some(Self::Draining),
            "stopped" => Some(Self::Stopped),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }

    pub fn transition(self, to: Self) -> Result<Self, StateTransitionError> {
        use RunState::*;
        let valid = matches!(
            (self, to),
            (Queued, Configuring | StopRequested | Failed)
                | (Configuring, Starting | Degraded | StopRequested | Failed)
                | (
                    Starting,
                    Ready | Running | Degraded | StopRequested | Failed
                )
                | (Ready, Running | Degraded | StopRequested | Failed)
                | (Running, Degraded | StopRequested | Failed)
                | (
                    Degraded,
                    Starting | Ready | Running | StopRequested | Failed
                )
                | (StopRequested, Draining | Failed)
                | (Draining, Stopped | Failed)
        );
        if valid {
            Ok(to)
        } else {
            Err(StateTransitionError { from: self, to })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_lifecycle_accepts_start_and_graceful_stop() {
        let state = RunState::Queued
            .transition(RunState::Configuring)
            .unwrap()
            .transition(RunState::Starting)
            .unwrap()
            .transition(RunState::Ready)
            .unwrap()
            .transition(RunState::Running)
            .unwrap()
            .transition(RunState::StopRequested)
            .unwrap()
            .transition(RunState::Draining)
            .unwrap()
            .transition(RunState::Stopped)
            .unwrap();
        assert_eq!(state, RunState::Stopped);
        assert!(state.is_terminal());
    }

    #[test]
    fn run_lifecycle_rejects_skipping_configuration() {
        let error = RunState::Queued.transition(RunState::Running).unwrap_err();
        assert_eq!(error.from, RunState::Queued);
        assert_eq!(error.to, RunState::Running);
    }

    #[test]
    fn terminal_states_reject_all_transitions_and_labels_roundtrip() {
        assert!(RunState::Stopped.is_terminal());
        assert!(RunState::Failed.is_terminal());
        assert!(RunState::Stopped.transition(RunState::Queued).is_err());
        assert!(RunState::Failed.transition(RunState::Running).is_err());
        assert!(RunState::Queued.transition(RunState::Stopped).is_err());
        assert_eq!(
            RunState::Queued
                .transition(RunState::StopRequested)
                .unwrap(),
            RunState::StopRequested
        );
        for state in [
            RunState::Queued,
            RunState::Configuring,
            RunState::Starting,
            RunState::Ready,
            RunState::Running,
            RunState::Degraded,
            RunState::StopRequested,
            RunState::Draining,
            RunState::Stopped,
            RunState::Failed,
        ] {
            assert_eq!(RunState::parse_label(state.as_str()), Some(state));
        }
    }
}
