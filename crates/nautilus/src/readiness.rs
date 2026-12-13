#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaperPhase {
    Prepared,
    NodeConstructed,
    DataConnected,
    InstrumentReady,
    StrategyStarted,
    FirstMarketData,
    Ready,
    Failed(ReadinessFailure),
    Stopping,
    Stopped,
    StopIncomplete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaperObservation {
    NodeConstructed,
    DataConnected,
    InstrumentReady,
    StrategyStarted,
    FirstMarketData,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadinessFailure {
    NodeConstruction,
    DataConnection,
    InstrumentAvailability,
    StrategyStartup,
    MarketData,
    Shutdown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadinessError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaperReadiness {
    phase: PaperPhase,
}

impl PaperReadiness {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            phase: PaperPhase::Prepared,
        }
    }

    #[must_use]
    pub const fn phase(&self) -> PaperPhase {
        self.phase
    }

    pub fn observe(&mut self, observation: PaperObservation) -> Result<(), ReadinessError> {
        let next = match (self.phase, observation) {
            (PaperPhase::Prepared, PaperObservation::NodeConstructed) => {
                PaperPhase::NodeConstructed
            }
            (PaperPhase::NodeConstructed, PaperObservation::DataConnected) => {
                PaperPhase::DataConnected
            }
            (PaperPhase::DataConnected, PaperObservation::InstrumentReady) => {
                PaperPhase::InstrumentReady
            }
            (PaperPhase::InstrumentReady, PaperObservation::StrategyStarted) => {
                PaperPhase::StrategyStarted
            }
            (PaperPhase::StrategyStarted, PaperObservation::FirstMarketData) => {
                PaperPhase::FirstMarketData
            }
            (PaperPhase::FirstMarketData, PaperObservation::Ready) => PaperPhase::Ready,
            _ => return Err(ReadinessError),
        };
        self.phase = next;
        Ok(())
    }

    pub fn fail(&mut self, failure: ReadinessFailure) -> Result<(), ReadinessError> {
        if matches!(self.phase, PaperPhase::Stopped | PaperPhase::StopIncomplete) {
            return Err(ReadinessError);
        }
        self.phase = PaperPhase::Failed(failure);
        Ok(())
    }

    pub fn begin_stop(&mut self) -> Result<(), ReadinessError> {
        if matches!(self.phase, PaperPhase::Stopped | PaperPhase::StopIncomplete) {
            return Err(ReadinessError);
        }
        self.phase = PaperPhase::Stopping;
        Ok(())
    }

    pub fn stopped(&mut self) -> Result<(), ReadinessError> {
        if self.phase != PaperPhase::Stopping {
            return Err(ReadinessError);
        }
        self.phase = PaperPhase::Stopped;
        Ok(())
    }

    pub fn stop_incomplete(&mut self) -> Result<(), ReadinessError> {
        if self.phase != PaperPhase::Stopping {
            return Err(ReadinessError);
        }
        self.phase = PaperPhase::StopIncomplete;
        Ok(())
    }
}

impl Default for PaperReadiness {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_advances_only_through_ordered_observations() {
        let mut readiness = PaperReadiness::new();
        for observation in [
            PaperObservation::NodeConstructed,
            PaperObservation::DataConnected,
            PaperObservation::InstrumentReady,
            PaperObservation::StrategyStarted,
            PaperObservation::FirstMarketData,
            PaperObservation::Ready,
        ] {
            readiness.observe(observation).unwrap();
        }
        assert_eq!(readiness.phase(), PaperPhase::Ready);
    }

    #[test]
    fn readiness_rejects_skipped_or_repeated_phases() {
        let mut readiness = PaperReadiness::new();
        assert!(
            readiness
                .observe(PaperObservation::InstrumentReady)
                .is_err()
        );
        assert_eq!(readiness.phase(), PaperPhase::Prepared);
    }

    #[test]
    fn repeated_market_data_is_not_a_ready_transition() {
        let mut readiness = PaperReadiness::new();
        for observation in [
            PaperObservation::NodeConstructed,
            PaperObservation::DataConnected,
            PaperObservation::InstrumentReady,
            PaperObservation::StrategyStarted,
            PaperObservation::FirstMarketData,
        ] {
            readiness.observe(observation).unwrap();
        }
        assert!(
            readiness
                .observe(PaperObservation::FirstMarketData)
                .is_err()
        );
        assert_eq!(readiness.phase(), PaperPhase::FirstMarketData);
    }

    #[test]
    fn readiness_marks_fatal_failure_and_rejects_later_progress() {
        let mut readiness = PaperReadiness::new();
        readiness.fail(ReadinessFailure::DataConnection).unwrap();
        assert_eq!(
            readiness.phase(),
            PaperPhase::Failed(ReadinessFailure::DataConnection)
        );
        assert!(
            readiness
                .observe(PaperObservation::NodeConstructed)
                .is_err()
        );
    }

    #[test]
    fn shutdown_timeout_never_reports_stopped() {
        let mut readiness = PaperReadiness::new();
        readiness.begin_stop().unwrap();
        readiness.stop_incomplete().unwrap();
        assert_eq!(readiness.phase(), PaperPhase::StopIncomplete);
    }
}
