use clap::Parser;
use std::process::ExitCode;
use verkstad::cli::Cli;

#[tokio::main]
async fn main() -> ExitCode {
    if std::env::args_os().nth(1).as_deref()
        == Some(std::ffi::OsStr::new("--internal-terminal-watch"))
    {
        return if verkstad::terminal_watcher().is_ok() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }
    match Cli::parse().execute().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("verkstad: {error:#}");
            ExitCode::FAILURE
        }
    }
}
