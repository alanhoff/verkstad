use clap::Parser;
use std::process::ExitCode;
use verkstad::cli::Cli;

#[tokio::main]
async fn main() -> ExitCode {
    match Cli::parse().execute().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("verkstad: {error:#}");
            ExitCode::FAILURE
        }
    }
}
