//! Historical commits share the canonical writer with live source windows.
pub(super) fn due(completed_live_windows: usize, source_idle: bool) -> bool {
    source_idle || completed_live_windows >= 5
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ready_backlog_gets_fifteen_commits_per_minute_with_live_work_between() {
        // Simulate 150 seconds of 500ms live windows. Source verification
        // completes on the next turn, matching apply_one's two-phase flow.
        let mut since_commit = 0;
        let mut checking = false;
        let mut commits = 0;
        for _ in 0..300 {
            since_commit += 1;
            if due(since_commit, false) {
                if checking {
                    assert!(since_commit >= 5, "live work must separate repairs");
                    commits += 1;
                    since_commit = 0;
                    checking = false;
                } else {
                    checking = true;
                }
            }
        }
        assert!(commits >= 38, "need >=15/minute, got {commits} in 150s");
    }

    #[test]
    fn idle_source_does_not_force_empty_live_windows() {
        assert!(due(0, true));
        for completed in 0..5 {
            assert!(!due(completed, false));
        }
        assert!(due(5, false));
    }
}
