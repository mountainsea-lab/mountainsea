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

/// Caches independently arriving lifecycle observations and advances the strict phase model only
/// when the next required observation is actually present.
#[derive(Clone, Debug)]
pub struct ReadinessTracker {
    readiness: PaperReadiness,
    observed: [bool; 5],
    next_index: usize,
}

impl ReadinessTracker {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            readiness: PaperReadiness::new(),
            observed: [false; 5],
            next_index: 0,
        }
    }

    #[must_use]
    pub const fn phase(&self) -> PaperPhase {
        self.readiness.phase()
    }

    pub fn observe(&mut self, observation: PaperObservation) -> Result<(), ReadinessError> {
        let index = match observation {
            PaperObservation::NodeConstructed => 0,
            PaperObservation::DataConnected => 1,
            PaperObservation::InstrumentReady => 2,
            PaperObservation::StrategyStarted => 3,
            PaperObservation::FirstMarketData => 4,
            PaperObservation::Ready => return Err(ReadinessError),
        };
        if self.observed[index] {
            return Ok(());
        }
        self.observed[index] = true;
        let sequence = [
            PaperObservation::NodeConstructed,
            PaperObservation::DataConnected,
            PaperObservation::InstrumentReady,
            PaperObservation::StrategyStarted,
            PaperObservation::FirstMarketData,
        ];
        while self.next_index < sequence.len() && self.observed[self.next_index] {
            self.readiness.observe(sequence[self.next_index])?;
            self.next_index += 1;
        }
        if self.next_index == sequence.len() {
            self.readiness.observe(PaperObservation::Ready)?;
        }
        Ok(())
    }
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
    fn lifecycle_events_can_arrive_out_of_order_without_skipping_readiness_gates() {
        let mut readiness = ReadinessTracker::new();
        readiness
            .observe(PaperObservation::NodeConstructed)
            .unwrap();
        readiness
            .observe(PaperObservation::InstrumentReady)
            .unwrap();
        readiness
            .observe(PaperObservation::StrategyStarted)
            .unwrap();
        readiness
            .observe(PaperObservation::FirstMarketData)
            .unwrap();
        assert_ne!(readiness.phase(), PaperPhase::Ready);

        readiness.observe(PaperObservation::DataConnected).unwrap();
        assert_eq!(readiness.phase(), PaperPhase::Ready);
    }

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
