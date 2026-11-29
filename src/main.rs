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
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            let code = error.exit_code();
            let width = if error.use_stderr() {
                verkstad::status::error_terminal_width()
            } else {
                verkstad::status::terminal_width()
            };
            if let Some(width) = width {
                let message = verkstad::status::wrap(&error.to_string(), width);
                if error.use_stderr() {
                    eprint!("{message}");
                } else {
                    print!("{message}");
                }
            } else {
                let _ = error.print();
            }
            return ExitCode::from(code as u8);
        }
    };
    match cli.execute().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let message = format!("verkstad: {error:#}");
            if let Some(width) = verkstad::status::error_terminal_width() {
                eprintln!("{}", verkstad::status::wrap(&message, width));
            } else {
                eprintln!("{message}");
            }
            ExitCode::FAILURE
        }
    }
}
