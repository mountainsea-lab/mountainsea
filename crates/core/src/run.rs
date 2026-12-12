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
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSpec {
    pub schema_version: u32,
    pub run_id: RunId,
    pub strategy: StrategyRef,
    pub trading_profile: TradingProfile,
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
    pub fn transition(self, to: Self) -> Result<Self, StateTransitionError> {
        use RunState::*;
        let valid = matches!(
            (self, to),
            (Queued, Configuring)
                | (Configuring, Starting | Failed)
                | (Starting, Ready | Running | Degraded | Failed)
                | (Ready, Running | StopRequested | Failed)
                | (Running, Degraded | StopRequested | Failed)
                | (Degraded, Running | StopRequested | Failed)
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
    }

    #[test]
    fn run_lifecycle_rejects_skipping_configuration() {
        let error = RunState::Queued.transition(RunState::Running).unwrap_err();
        assert_eq!(error.from, RunState::Queued);
        assert_eq!(error.to, RunState::Running);
    }
}
