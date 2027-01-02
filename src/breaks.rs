//! Reminder after a stretch of computer use without a break.
//!
//! "Use" is the active time ActivityWatch shows everywhere else: input, sound in the
//! focused browser tab, and apps that match the always-active pattern.
use anyhow::{anyhow, Result};
use aw_client_rust::queries::{DesktopQueryParams, QueryParams, QueryParamsBase};
use chrono::{DateTime, Duration, Utc};
use crossbeam_channel::{Receiver, RecvTimeoutError};
use std::thread;
use std::time;

use crate::telemetry::AlertType;

const POLL_INTERVAL: time::Duration = time::Duration::from_secs(10);
/// How far back a look goes at most: the first one, and one after an outage.
const MAX_LOOKBACK_HOURS: i64 = 12;
/// After this long without a look, the watchers may have something to deliver late.
const OUTAGE_MINUTES: i64 = 1;
/// How long after an outage to keep looking back to its start for that.
const CATCH_UP_MINUTES: i64 = 5;

type Period = (DateTime<Utc>, DateTime<Utc>);

struct BreakReminder {
    after: Duration,
    break_length: Duration,
    last_look: Option<DateTime<Utc>>,
    /// The latest outage: the last look before it and the first one after.
    outage: Option<Period>,
    /// The latest stretch of use without a break, from its start to the last use seen.
    stretch: Option<Period>,
    /// Last use at the time of the latest reminder.
    reminded_at: Option<DateTime<Utc>>,
}

impl BreakReminder {
    fn new(after_minutes: u32, break_length_minutes: u32) -> Self {
        Self {
            after: Duration::minutes(after_minutes.into()),
            break_length: Duration::minutes(break_length_minutes.max(1).into()),
            last_look: None,
            outage: None,
            stretch: None,
            reminded_at: None,
        }
    }

    /// Far enough to see a whole stretch, and everything since the last successful look.
    /// Just after an outage, everything since the last look before it.
    fn lookback(&self, now: DateTime<Utc>) -> Duration {
        let max = Duration::hours(MAX_LOOKBACK_HOURS);
        let catch_up = Duration::minutes(CATCH_UP_MINUTES);
        let seen_until = match self.outage {
            Some((before, after)) if now - after < catch_up => Some(before),
            _ => self.last_look,
        };
        let unseen = seen_until.map_or(max, |look| (now - look).min(max));
        unseen.max(self.after + self.break_length)
    }

    /// Takes the active periods of the last `lookback()`, oldest first. Returns how long
    /// the computer has been in use without a break when it is time to say so.
    ///
    /// Only a gap between two periods is a break. That the last use is long ago proves
    /// nothing: after an outage the watchers deliver what they recorded a little later.
    fn check(&mut self, now: DateTime<Utc>, active: &[Period]) -> Option<Duration> {
        if let Some(look) = self.last_look {
            if now - look > Duration::minutes(OUTAGE_MINUTES) {
                self.outage = Some((look, now));
            }
        }
        self.last_look = Some(now);
        // A stretch that ends in the future is from before the clock was set back.
        let mut stretch = self.stretch.filter(|(_, end)| *end <= now);
        let known_start = stretch.map(|(start, _)| start);
        for &(from, to) in active {
            if known_start.is_some_and(|start| start - to >= self.break_length) {
                continue; // before the last break
            }
            stretch = match stretch {
                Some((start, end)) if from - end < self.break_length => {
                    Some((start.min(from), end.max(to)))
                }
                _ => Some((from, to)),
            };
        }
        self.stretch = stretch;

        let (start, last_use) = stretch?;
        let since = self
            .reminded_at
            .filter(|at| (start..=last_use).contains(at))
            .unwrap_or(start);
        // Up to the last use, not to now: nobody is reminded for time spent away.
        if now - last_use >= self.break_length || last_use - since < self.after {
            return None;
        }
        self.reminded_at = Some(last_use);
        Some(last_use - start)
    }
}

fn active_periods(hostname: &str, start: DateTime<Utc>, end: DateTime<Utc>) -> Result<Vec<Period>> {
    let client = crate::AW_CLIENT
        .get()
        .ok_or_else(|| anyhow!("Client not initialized"))?;
    // Asked every few seconds, so nothing here logs a failure itself: the caller does, once.
    let bid_browsers = crate::fetch_browser_buckets(client, hostname)?;
    let pattern = client.get_setting("always_active_pattern").ok();
    let params = QueryParams::Desktop(DesktopQueryParams {
        base: QueryParamsBase {
            bid_browsers,
            classes: vec![],
            filter_classes: vec![],
            filter_afk: true,
            include_audible: true,
        },
        bid_window: format!("aw-watcher-window_{hostname}"),
        bid_afk: format!("aw-watcher-afk_{hostname}"),
        always_active_pattern: crate::normalize_always_active_pattern(
            pattern.as_ref().and_then(|v| v.as_str()),
        ),
    });
    let query = format!(
        "{};\nRETURN = sort_by_timestamp(not_afk);",
        crate::canonical_events(&params)
    );
    let result = client.query(&query, vec![(start, end)])?;
    let events = result
        .first()
        .and_then(|r| r.as_array())
        .ok_or_else(|| anyhow!("No query results"))?;
    events
        .iter()
        .map(|event| {
            let start = event["timestamp"]
                .as_str()
                .ok_or_else(|| anyhow!("Event without timestamp"))?
                .parse::<DateTime<Utc>>()?;
            let seconds = event["duration"].as_f64().unwrap_or(0.0);
            Ok((
                start,
                start + Duration::milliseconds((seconds * 1000.0) as i64),
            ))
        })
        .collect()
}

pub fn start(hostname: String, after_minutes: u32, length_minutes: u32, shutdown: Receiver<()>) {
    log::info!("Reminding of a break after {after_minutes} minutes without one");
    thread::spawn(move || {
        let mut reminder = BreakReminder::new(after_minutes, length_minutes);
        let mut failing = false;
        loop {
            let now = Utc::now();
            match active_periods(&hostname, now - reminder.lookback(now), now) {
                Ok(active) => {
                    failing = false;
                    if let Some(used) = reminder.check(now, &active) {
                        let message =
                            format!("{} at the computer without a break", crate::to_hms(used));
                        if let Err(e) =
                            crate::notify(AlertType::Break, "Time for a break", &message)
                        {
                            log::error!("Failed to send break reminder: {e}");
                        }
                    }
                }
                // Once per outage: before the watchers' first data every query fails.
                Err(e) if !failing => {
                    failing = true;
                    log::warn!("Can't tell yet when a break is due: {e}");
                }
                Err(_) => {}
            }
            match shutdown.recv_timeout(POLL_INTERVAL) {
                Err(RecvTimeoutError::Timeout) => continue,
                _ => break,
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(minute: f64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + (minute * 60.0) as i64, 0).unwrap()
    }

    /// Runs the reminder every 10 s through a day with these active periods (in minutes).
    /// While `down`, the server can't be asked; what it missed arrives a minute after.
    /// Returns (minute, minutes of use) per reminder.
    fn reminders(
        (after, length): (u32, u32),
        active: &[(f64, f64)],
        down: (f64, f64),
        until: f64,
    ) -> Vec<(i64, i64)> {
        let mut reminder = BreakReminder::new(after, length);
        let mut fired = vec![];
        for tick in 0..(until * 6.0) as i64 {
            let now = tick as f64 / 6.0;
            if (down.0..down.1).contains(&now) {
                continue;
            }
            let stale = (down.1..down.1 + 1.0).contains(&now);
            let to = if stale { down.0 } else { now };
            let from = now - reminder.lookback(at(now)).num_seconds() as f64 / 60.0;
            let seen: Vec<Period> = active
                .iter()
                .filter(|(start, end)| *start <= to && *end > from && to > from)
                .map(|(start, end)| (at(start.max(from)), at(end.min(to))))
                .collect();
            if let Some(used) = reminder.check(at(now), &seen) {
                fired.push((now as i64, used.num_minutes()));
            }
        }
        fired
    }

    const NEVER: (f64, f64) = (-1.0, -1.0);

    #[test]
    fn reminds_again_until_there_is_a_break() {
        let day = [(0.0, 130.0), (140.0, 205.0)];
        assert_eq!(
            reminders((60, 5), &day, NEVER, 220.0),
            [(60, 60), (120, 120), (200, 60)]
        );
    }

    #[test]
    fn a_short_pause_is_not_a_break() {
        let day = [(0.0, 30.0), (34.0, 70.0)];
        assert_eq!(reminders((60, 5), &day, NEVER, 80.0), [(60, 60)]);
    }

    #[test]
    fn no_reminder_while_away() {
        // Gone just before the hour, back before it counts as a break.
        let day = [(0.0, 59.5), (63.0, 70.0)];
        assert_eq!(reminders((60, 5), &day, NEVER, 80.0), [(63, 63)]);
        assert_eq!(reminders((60, 5), &[(0.0, 59.5)], NEVER, 200.0), []);
    }

    /// Asleep, or the server down: nobody looked during the break.
    #[test]
    fn a_break_nobody_watched_counts() {
        for back in [60.0, 95.0, 170.0, 1000.0] {
            let day = [(0.0, 50.0), (back, back + 65.0)];
            let due = back as i64 + 60;
            assert_eq!(
                reminders((60, 5), &day, (49.9, back + 0.2), back + 65.0),
                [(due, 60)],
                "back at {back}"
            );
        }
    }

    #[test]
    fn an_outage_is_not_a_break() {
        let day = [(0.0, 130.0)];
        assert_eq!(
            reminders((60, 5), &day, (30.0, 40.0), 110.0),
            [(60, 60)],
            "short"
        );
        assert_eq!(
            reminders((20, 5), &day, (10.0, 90.0), 100.0),
            [(91, 91)],
            "long"
        );
    }

    #[test]
    fn knows_the_time_before_it_was_started() {
        let mut reminder = BreakReminder::new(60, 5);
        let used = reminder.check(at(200.0), &[(at(0.0), at(50.0)), (at(80.0), at(200.0))]);
        assert_eq!(used, Some(Duration::minutes(120)));
        assert_eq!(reminder.check(at(201.0), &[(at(136.0), at(201.0))]), None);
    }

    #[test]
    fn started_while_the_user_is_away_it_stays_quiet() {
        let mut reminder = BreakReminder::new(60, 5);
        assert_eq!(reminder.check(at(200.0), &[(at(0.0), at(190.0))]), None);
    }

    #[test]
    fn looks_back_to_the_last_look() {
        let mut reminder = BreakReminder::new(20, 5);
        assert_eq!(reminder.lookback(at(0.0)), Duration::hours(12));
        reminder.check(at(0.0), &[]);
        assert_eq!(reminder.lookback(at(1.0)), Duration::minutes(25));
        assert_eq!(reminder.lookback(at(90.0)), Duration::minutes(90));
        assert_eq!(reminder.lookback(at(9000.0)), Duration::hours(12));
        // What the watchers deliver late is still seen for a while.
        reminder.check(at(90.0), &[]);
        assert_eq!(reminder.lookback(at(91.0)), Duration::minutes(91));
        reminder.check(at(91.0), &[]);
        assert_eq!(reminder.lookback(at(94.0)), Duration::minutes(94));
        assert_eq!(reminder.lookback(at(95.0)), Duration::minutes(25));
    }

    /// Older watchers store a period twice, the second time shorter (aw-watcher-afk#61).
    #[test]
    fn a_period_stored_twice_counts_once() {
        let mut reminder = BreakReminder::new(60, 5);
        let active = [(at(0.0), at(60.0)), (at(0.0), at(10.0))];
        assert_eq!(
            reminder.check(at(60.0), &active),
            Some(Duration::minutes(60))
        );
    }

    #[test]
    fn a_clock_set_back_does_not_silence_it() {
        let mut reminder = BreakReminder::new(60, 5);
        let ahead = [(at(60.0), at(121.0))];
        assert!(reminder.check(at(121.0), &ahead).is_some());
        assert_eq!(reminder.check(at(10.0), &[(at(0.0), at(10.0))]), None);
        assert!(reminder.check(at(60.0), &[(at(0.0), at(60.0))]).is_some());
    }
}
