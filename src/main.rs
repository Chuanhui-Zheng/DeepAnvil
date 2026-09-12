mod cli;

fn main() {
    #[cfg(windows)]
    deepanvil_runtime::command::clear_current_process_std_handle_inheritance();

    // Dropped by hand: `process::exit` runs no destructors, and the console
    // outlives this process.
    let console = deepanvil_runtime::command::Utf8ConsoleOutput::enter();
    let code = cli::run();
    drop(console);
    std::process::exit(code);
}
