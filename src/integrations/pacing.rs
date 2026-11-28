use crate::config::Transport;
use chrono::Utc;
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Clone, Default)]
pub(super) struct Pace(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    next_ms: i64,
    failures: u32,
}

impl Pace {
    pub(super) async fn next_allowed_ms(&self) -> Option<i64> {
        let next = self.0.lock().await.next_ms;
        (next > Utc::now().timestamp_millis()).then_some(next)
    }

    pub(super) async fn cooldown(
        &self,
        limits: &Transport,
        retry: bool,
        reset: Option<i64>,
    ) -> Option<i64> {
        let now = Utc::now().timestamp_millis();
        let mut pace = self.0.lock().await;
        if retry {
            let interval = limits
                .backoff_initial_seconds
                .saturating_mul(1u64 << pace.failures.min(31))
                .min(limits.backoff_max_seconds);
            pace.next_ms =
                pace.next_ms.max(now.saturating_add(
                    i64::try_from(interval.saturating_mul(1000)).unwrap_or(i64::MAX),
                ));
            pace.failures = pace.failures.saturating_add(1);
        } else if pace.next_ms <= now {
            pace.failures = 0;
        }
        if let Some(reset) = reset {
            pace.next_ms = pace.next_ms.max(reset);
        }
        (pace.next_ms > now).then_some(pace.next_ms)
    }
}
