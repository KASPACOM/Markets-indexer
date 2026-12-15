//! Pace preparation without increasing database concurrency or retry frequency.
use std::time::Duration;

pub(super) fn delay(prepared: Option<usize>) -> Duration {
    match prepared {
        // A full prepared pair means useful work is flowing. Keep the existing
        // two leases and all per-job retry dates, but visit the queue sooner.
        Some(2) => Duration::from_millis(500),
        _ => Duration::from_secs(2),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_queue_sweep_is_at_least_three_times_faster() {
        // Two leased jobs per pass, as in prepare(). Include simulated
        // database work, not only sleeps, in a 6,000-obligation retry sweep.
        let mut old = Duration::ZERO;
        let mut new = Duration::ZERO;
        for pass in 0..3_000 {
            let work = Duration::from_millis(if pass % 2 == 0 { 20 } else { 100 });
            old += work + Duration::from_secs(2);
            new += work + delay(Some(2));
        }
        assert!(new * 3 <= old, "queue sweep: old={old:?}, new={new:?}");
    }

    #[test]
    fn idle_partial_and_error_passes_keep_backoff() {
        for prepared in [None, Some(0), Some(1)] {
            assert_eq!(delay(prepared), Duration::from_secs(2));
        }
    }

    #[test]
    fn busy_preparation_always_yields() {
        assert!(delay(Some(2)) >= Duration::from_millis(500));
    }
}
