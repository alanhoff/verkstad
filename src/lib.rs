pub mod cli;
pub mod config;
mod control;
pub mod domain;
pub mod gateway;
pub mod integrations;
mod observability;
mod operator;
mod providers;
pub mod runtime;
pub mod scheduler;
mod service;
pub mod status;
pub mod store;

/// Internal terminal restoration child; not a stable CLI interface.
#[doc(hidden)]
pub fn terminal_watcher() -> anyhow::Result<()> {
    control::run_terminal_watcher()
}
