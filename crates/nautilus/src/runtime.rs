use crate::{PaperNodeRegistrations, smoke::NautilusSmokeStrategy};
use nautilus_model::identifiers::StrategyId;

fn run_lifecycle<T, E>(
    build: impl FnOnce() -> Result<T, E>,
    add_strategy: impl FnOnce(T) -> Result<T, E>,
) -> Result<T, E> {
    add_strategy(build()?)
}

/// Build the registered Paper node, attach the native smoke strategy while Idle, and run it.
///
/// This is the only API that starts the Paper node or opens configured public market-data
/// connections. Callers must expose it only behind an explicit runtime command.
pub async fn run_paper_node(registrations: PaperNodeRegistrations) -> anyhow::Result<()> {
    let strategy_id = StrategyId::from("SMOKE-001");
    let run_spec = registrations.spec.clone();
    let strategy = NautilusSmokeStrategy::new(strategy_id, &run_spec)?;
    let mut node = run_lifecycle(
        || registrations.into_builder().build(),
        |mut node| {
            node.add_strategy(strategy)?;
            Ok(node)
        },
    )?;
    node.run().await
}

#[cfg(test)]
mod tests {
    use super::run_lifecycle;
    use std::cell::RefCell;

    #[test]
    fn lifecycle_registers_strategy_only_after_successful_build() {
        let events = RefCell::new(Vec::new());
        let node = run_lifecycle(
            || {
                events.borrow_mut().push("build");
                Ok::<_, ()>("node")
            },
            |node| {
                events.borrow_mut().push("add_strategy");
                Ok(node)
            },
        )
        .unwrap();
        assert_eq!(node, "node");
        assert_eq!(*events.borrow(), ["build", "add_strategy"]);
    }

    #[test]
    fn failed_build_prevents_strategy_registration() {
        let events = RefCell::new(Vec::new());
        let result = run_lifecycle(
            || {
                events.borrow_mut().push("build");
                Err::<(), _>("failed")
            },
            |()| {
                events.borrow_mut().push("add_strategy");
                Ok(())
            },
        );
        assert_eq!(result, Err("failed"));
        assert_eq!(*events.borrow(), ["build"]);
    }
}
