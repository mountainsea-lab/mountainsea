fn main() {
    let exit_code = mountainsea_worker::run_backtest_worker_from_env();
    if exit_code != 0 {
        std::process::exit(exit_code);
    }
}
