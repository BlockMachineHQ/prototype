//! Pure comparison and text rendering for a collected window. No I/O, no
//! async — everything here is unit-testable over synthetic samples.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::time::{Duration, Instant};

use crate::collect::BenchRun;
use crate::status::StatusKey;

/// Per-status head-to-head row. All deltas are signed `A − B` in
/// milliseconds (negative: A arrived first), measured on the bench's
/// arrival clock.
pub struct StatusRow {
    pub status: StatusKey,
    pub common: usize,
    pub a_first: usize,
    pub b_first: usize,
    pub ties: usize,
    pub median_delta_ms: Option<f64>,
    pub mean_delta_ms: Option<f64>,
    pub p95_abs_ms: Option<f64>,
    pub max_abs_ms: Option<f64>,
    pub a_only: usize,
    pub b_only: usize,
}

/// Max slot per status per side, for the progression table.
struct Progression {
    status: StatusKey,
    a: Option<u64>,
    b: Option<u64>,
}

/// Outcome on the primary status.
pub enum Verdict {
    Winner {
        label: String,
        first: usize,
        common: usize,
        median_ahead_ms: Option<f64>,
    },
    HeadToHeadTie {
        a_first: usize,
        b_first: usize,
        common: usize,
    },
    NoCommon,
}

/// The full comparison of one window, ready to render.
pub struct Report {
    a_label: String,
    b_label: String,
    a_endpoint: String,
    b_endpoint: String,
    a_live: Duration,
    b_live: Duration,
    a_ended: Option<String>,
    b_ended: Option<String>,
    requested: Duration,
    observed: Duration,
    tie_ms: f64,
    a_updates: u64,
    b_updates: u64,
    rows: Vec<StatusRow>,
    progression: Vec<Progression>,
}

impl Report {
    pub fn compare(run: &BenchRun, tie_ms: f64) -> Self {
        let mut rows = Vec::new();
        let mut progression = Vec::new();
        for status in StatusKey::DISPLAY_ORDER {
            let a_slots: HashMap<u64, Instant> = run
                .a
                .first
                .iter()
                .filter(|((_, key), _)| *key == status)
                .map(|((slot, _), arrival)| (*slot, *arrival))
                .collect();
            let b_slots: HashMap<u64, Instant> = run
                .b
                .first
                .iter()
                .filter(|((_, key), _)| *key == status)
                .map(|((slot, _), arrival)| (*slot, *arrival))
                .collect();
            let a_only = a_slots
                .keys()
                .filter(|slot| !b_slots.contains_key(*slot))
                .count();
            let b_only = b_slots
                .keys()
                .filter(|slot| !a_slots.contains_key(*slot))
                .count();
            if a_slots.is_empty() && b_slots.is_empty() {
                continue;
            }
            let mut deltas: Vec<f64> = a_slots
                .iter()
                .filter(|(slot, _)| b_slots.contains_key(*slot))
                .map(|(slot, a_time)| signed_delta_ms(*a_time, b_slots[slot]))
                .collect();
            deltas.sort_by(f64::total_cmp);
            let common = deltas.len();
            let (a_first, b_first, ties) = deltas.iter().fold(
                (0usize, 0usize, 0usize),
                |(a_first, b_first, ties), delta| {
                    if *delta < -tie_ms {
                        (a_first + 1, b_first, ties)
                    } else if *delta > tie_ms {
                        (a_first, b_first + 1, ties)
                    } else {
                        (a_first, b_first, ties + 1)
                    }
                },
            );
            rows.push(StatusRow {
                status,
                common,
                a_first,
                b_first,
                ties,
                median_delta_ms: median(&deltas),
                mean_delta_ms: mean(&deltas),
                p95_abs_ms: percentile_abs(&deltas, 95),
                max_abs_ms: max_abs(&deltas),
                a_only,
                b_only,
            });
            progression.push(Progression {
                status,
                a: run.a.max_slot(status),
                b: run.b.max_slot(status),
            });
        }
        Self {
            a_label: run.a.label.clone(),
            b_label: run.b.label.clone(),
            a_endpoint: run.a.endpoint.clone(),
            b_endpoint: run.b.endpoint.clone(),
            a_live: run.a_live,
            b_live: run.b_live,
            a_ended: run.a_ended.clone(),
            b_ended: run.b_ended.clone(),
            requested: run.requested,
            observed: run.observed,
            tie_ms,
            a_updates: run.a.total_updates,
            b_updates: run.b.total_updates,
            rows,
            progression,
        }
    }

    pub fn row(&self, status: StatusKey) -> Option<&StatusRow> {
        self.rows.iter().find(|row| row.status == status)
    }

    pub fn has_status(&self, status: StatusKey) -> bool {
        self.row(status).is_some()
    }

    /// Head-to-head verdict on `primary`: the endpoint whose notification
    /// arrived first on more common slots wins.
    pub fn verdict(&self, primary: StatusKey) -> Verdict {
        let Some(row) = self.row(primary) else {
            return Verdict::NoCommon;
        };
        if row.common == 0 {
            return Verdict::NoCommon;
        }
        if row.a_first == row.b_first {
            return Verdict::HeadToHeadTie {
                a_first: row.a_first,
                b_first: row.b_first,
                common: row.common,
            };
        }
        if row.a_first > row.b_first {
            Verdict::Winner {
                label: self.a_label.clone(),
                first: row.a_first,
                common: row.common,
                median_ahead_ms: row.median_delta_ms.map(|delta| -delta),
            }
        } else {
            Verdict::Winner {
                label: self.b_label.clone(),
                first: row.b_first,
                common: row.common,
                median_ahead_ms: row.median_delta_ms,
            }
        }
    }

    pub fn render(&self, primary: StatusKey) -> String {
        let mut out = String::new();
        let _ = writeln!(out, "bm-bench — Yellowstone slot-stream head-to-head");
        let _ = writeln!(
            out,
            "  A: {}  (label {}, live +{:.2}s)",
            self.a_endpoint,
            self.a_label,
            self.a_live.as_secs_f64()
        );
        let _ = writeln!(
            out,
            "  B: {}  (label {}, live +{:.2}s)",
            self.b_endpoint,
            self.b_label,
            self.b_live.as_secs_f64()
        );
        let _ = writeln!(
            out,
            "  window: {} s from both-live (observed {:.1} s); delta = {} − {} arrival, ms (negative: {} first); tie |Δ| ≤ {:.0} ms",
            self.requested.as_secs(),
            self.observed.as_secs_f64(),
            self.a_label,
            self.b_label,
            self.a_label,
            self.tie_ms,
        );

        let first_w = 8usize
            .max(self.a_label.len() + 6)
            .max(self.b_label.len() + 6);
        let _ = writeln!(
            out,
            "\nstatus            common  {:>first_w$}  {:>first_w$}  tie   med Δms  mean Δms  p95 |Δ|ms  max |Δ|ms  A-only  B-only",
            format!("{}-first", self.a_label),
            format!("{}-first", self.b_label),
        );
        for row in &self.rows {
            let _ = writeln!(
                out,
                "{:<16}  {:>6}  {:>first_w$}  {:>first_w$}  {:>3}  {:>8}  {:>8}  {:>9}  {:>9}  {:>6}  {:>6}",
                row.status.label(),
                row.common,
                row.a_first,
                row.b_first,
                row.ties,
                ms(row.median_delta_ms),
                ms(row.mean_delta_ms),
                ms(row.p95_abs_ms),
                ms(row.max_abs_ms),
                row.a_only,
                row.b_only,
            );
        }

        let _ = writeln!(out, "\nstream health:");
        let _ = writeln!(
            out,
            "  A: {}",
            self.a_ended.as_deref().unwrap_or("ok for the full window")
        );
        let _ = writeln!(
            out,
            "  B: {}",
            self.b_ended.as_deref().unwrap_or("ok for the full window")
        );

        let _ = writeln!(
            out,
            "\nslot progression (max slot seen; updates {} / {}):",
            self.a_updates, self.b_updates
        );
        let header: Vec<&str> = self
            .progression
            .iter()
            .map(|column| column.status.label())
            .collect();
        let _ = writeln!(out, "  endpoint  {}", header.join("  "));
        let a_row: Vec<String> = self
            .progression
            .iter()
            .map(|column| slot_cell(column.a))
            .collect();
        let b_row: Vec<String> = self
            .progression
            .iter()
            .map(|column| slot_cell(column.b))
            .collect();
        let _ = writeln!(out, "  {:<8}  {}", self.a_label, a_row.join("  "));
        let _ = writeln!(out, "  {:<8}  {}", self.b_label, b_row.join("  "));

        let _ = writeln!(out);
        match self.verdict(primary) {
            Verdict::Winner {
                label,
                first,
                common,
                median_ahead_ms,
            } => {
                let share = (first as f64 / common as f64) * 100.0;
                match median_ahead_ms {
                    Some(ahead) => {
                        let _ = writeln!(
                            out,
                            "winner ({}): {} — first on {}/{} common slots ({share:.1}%), median {ahead:.1} ms ahead",
                            primary.label(),
                            label,
                            first,
                            common
                        );
                    }
                    None => {
                        let _ = writeln!(
                            out,
                            "winner ({}): {} — first on {}/{} common slots ({share:.1}%)",
                            primary.label(),
                            label,
                            first,
                            common
                        );
                    }
                }
            }
            Verdict::HeadToHeadTie {
                a_first,
                b_first,
                common,
            } => {
                let _ = writeln!(
                    out,
                    "no verdict ({}): head-to-head tie {}-{} over {common} common slots",
                    primary.label(),
                    a_first,
                    b_first
                );
            }
            Verdict::NoCommon => {
                let _ = writeln!(
                    out,
                    "no verdict ({}): no common slots with that status",
                    primary.label()
                );
            }
        }
        let _ = writeln!(
            out,
            "note: deltas use the bench's single-host arrival clock ({} − {}); server created_at is not comparable across hosts.",
            self.a_label, self.b_label
        );
        if self.has_status(StatusKey::Confirmed) {
            let _ = writeln!(
                out,
                "note: bm CONFIRMED is its 52% duplicate-confirmation gate, not Solana `confirmed`."
            );
        }
        out
    }
}

fn slot_cell(slot: Option<u64>) -> String {
    slot.map(|slot| format!("{slot}"))
        .unwrap_or_else(|| "-".to_owned())
}

fn ms(value: Option<f64>) -> String {
    value
        .map(|value| format!("{value:.1}"))
        .unwrap_or_else(|| "-".to_owned())
}

/// Signed `a − b` in milliseconds; Instants are not totally ordered, so
/// measure whichever direction is representable.
fn signed_delta_ms(a: Instant, b: Instant) -> f64 {
    match a.checked_duration_since(b) {
        Some(delta) => delta.as_secs_f64() * 1000.0,
        None => -(b.duration_since(a).as_secs_f64() * 1000.0),
    }
}

fn median(sorted: &[f64]) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let middle = sorted.len() / 2;
    Some(if sorted.len() % 2 == 1 {
        sorted[middle]
    } else {
        (sorted[middle - 1] + sorted[middle]) / 2.0
    })
}

fn mean(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    Some(values.iter().sum::<f64>() / values.len() as f64)
}

/// Nearest-rank percentile over the magnitudes of the (signed) deltas.
fn percentile_abs(sorted: &[f64], percent: u64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let mut magnitudes: Vec<f64> = sorted.iter().map(|delta| delta.abs()).collect();
    magnitudes.sort_by(f64::total_cmp);
    let rank = (magnitudes.len() * percent as usize)
        .div_ceil(100)
        .min(magnitudes.len());
    Some(magnitudes[rank - 1])
}

fn max_abs(values: &[f64]) -> Option<f64> {
    values
        .iter()
        .map(|value| value.abs())
        .fold(None, |best, value| {
            Some(match best {
                Some(best) if best >= value => best,
                _ => value,
            })
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collect::EndpointSamples;

    /// Build one endpoint's samples from `(slot, status, ms-offset)` rows
    /// against a shared base so A/B deltas are exactly the offset
    /// differences.
    fn samples(base: Instant, label: &str, rows: &[(u64, StatusKey, u64)]) -> EndpointSamples {
        let mut first = HashMap::new();
        for (slot, status, offset_ms) in rows {
            first.insert((*slot, *status), base + Duration::from_millis(*offset_ms));
        }
        EndpointSamples {
            label: label.to_owned(),
            endpoint: label.to_owned(),
            first,
            total_updates: rows.len() as u64,
        }
    }

    fn sides(
        a_rows: &[(u64, StatusKey, u64)],
        b_rows: &[(u64, StatusKey, u64)],
    ) -> (EndpointSamples, EndpointSamples) {
        let base = Instant::now();
        (samples(base, "A", a_rows), samples(base, "B", b_rows))
    }

    fn run(a: EndpointSamples, b: EndpointSamples) -> BenchRun {
        BenchRun {
            a,
            b,
            a_live: Duration::from_millis(10),
            b_live: Duration::from_millis(20),
            a_ended: None,
            b_ended: None,
            requested: Duration::from_secs(60),
            observed: Duration::from_secs(60),
        }
    }

    #[test]
    fn head_to_head_counts_and_deltas() {
        // A arrives first on slots 1-2, B on 3-4, tie on 5; deltas
        // -10, -20, +30, +50, 0 (A − B ms).
        let (a, b) = sides(
            &[
                (1, StatusKey::Processed, 0),
                (2, StatusKey::Processed, 0),
                (3, StatusKey::Processed, 30),
                (4, StatusKey::Processed, 50),
                (5, StatusKey::Processed, 10),
                (9, StatusKey::Processed, 5), // A-only
            ],
            &[
                (1, StatusKey::Processed, 10),
                (2, StatusKey::Processed, 20),
                (3, StatusKey::Processed, 0),
                (4, StatusKey::Processed, 0),
                (5, StatusKey::Processed, 10),
                (8, StatusKey::Processed, 5), // B-only
            ],
        );
        let report = Report::compare(&run(a, b), 1.0);
        let row = report.row(StatusKey::Processed).expect("processed row");
        assert_eq!(row.common, 5);
        assert_eq!(row.a_first, 2);
        assert_eq!(row.b_first, 2);
        assert_eq!(row.ties, 1);
        assert_eq!(row.a_only, 1);
        assert_eq!(row.b_only, 1);
        assert_eq!(row.median_delta_ms, Some(0.0));
        assert!((row.mean_delta_ms.unwrap() - 10.0).abs() < 1e-9);
        // Magnitudes 0,10,20,30,50 → nearest-rank p95 = 50.
        assert_eq!(row.p95_abs_ms, Some(50.0));
        assert_eq!(row.max_abs_ms, Some(50.0));

        let Verdict::HeadToHeadTie {
            a_first,
            b_first,
            common,
        } = report.verdict(StatusKey::Processed)
        else {
            panic!("expected a head-to-head tie");
        };
        assert_eq!((a_first, b_first, common), (2, 2, 5));
    }

    #[test]
    fn clear_winner_is_declared_with_median_lead() {
        let (a, b) = sides(
            &[
                (1, StatusKey::Processed, 100),
                (2, StatusKey::Processed, 100),
                (3, StatusKey::Processed, 100),
            ],
            &[
                (1, StatusKey::Processed, 60),
                (2, StatusKey::Processed, 40),
                (3, StatusKey::Processed, 80),
            ],
        );
        let report = Report::compare(&run(a, b), 1.0);
        let Verdict::Winner {
            label,
            first,
            common,
            median_ahead_ms,
        } = report.verdict(StatusKey::Processed)
        else {
            panic!("expected a winner");
        };
        assert_eq!((label.as_str(), first, common), ("B", 3, 3));
        assert!((median_ahead_ms.unwrap() - 40.0).abs() < 1e-9);
    }

    #[test]
    fn absent_status_renders_no_verdict_and_missing_columns() {
        let base = Instant::now();
        let a = samples(base, "A", &[(1, StatusKey::Confirmed, 0)]);
        let b = samples(base, "B", &[]);
        let report = Report::compare(&run(a, b), 1.0);
        assert!(!report.has_status(StatusKey::Processed));
        assert!(matches!(
            report.verdict(StatusKey::Processed),
            Verdict::NoCommon
        ));
        let text = report.render(StatusKey::Processed);
        assert!(
            text.contains("no verdict (processed): no common slots"),
            "{text}"
        );
        assert!(text.contains("52%"), "confirmed caveat: {text}");
    }

    #[test]
    fn status_disagreement_counts_only_what_both_see() {
        // Slot 7 confirmed on A but only processed on B: confirmed is
        // A-only; processed is B-only.
        let base = Instant::now();
        let a = samples(base, "A", &[(7, StatusKey::Confirmed, 0)]);
        let b = samples(base, "B", &[(7, StatusKey::Processed, 0)]);
        let report = Report::compare(&run(a, b), 1.0);
        assert_eq!(report.row(StatusKey::Confirmed).unwrap().a_only, 1);
        assert_eq!(report.row(StatusKey::Processed).unwrap().b_only, 1);
    }

    #[test]
    fn median_and_percentile_shapes() {
        assert_eq!(median(&[]), None);
        assert_eq!(mean(&[]), None);
        assert_eq!(percentile_abs(&[], 95), None);
        // Sorted deltas 1..=5: odd median = 3, p95 rank ceil(4.75)=5 → 5.
        let odd = [1.0, 2.0, 3.0, 4.0, 5.0];
        assert_eq!(median(&odd), Some(3.0));
        assert_eq!(percentile_abs(&odd, 95), Some(5.0));
        // Sorted deltas 1..=4: even median = 2.5, p95 rank ceil(3.8)=4 → 4.
        let even = [1.0, 2.0, 3.0, 4.0];
        assert_eq!(median(&even), Some(2.5));
        assert_eq!(percentile_abs(&even, 95), Some(4.0));
        // Single sample: median = p95 = the value.
        assert_eq!(median(&[7.0]), Some(7.0));
        assert_eq!(percentile_abs(&[7.0], 95), Some(7.0));
    }
}
