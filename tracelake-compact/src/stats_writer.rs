use crate::compactor::TraceGroup;
use chrono::DateTime;
use std::collections::BTreeSet;
use tracelake_core::trace_summary::NO_ID;
use tracelake_core::{MAX_PRUNING_SET_VALUES, SegmentStats, SummaryTable};

/// Computes a segment's stats from its traces and its summary, which must be
/// built from the same traces.
///
/// The span-level bounds (start, end, latency, cost, score) cover every stored
/// span row, a superset of the live spans, so they never exclude a live value.
/// Trace starts and the pruning sets come from the summary's live spans: a
/// span_id stored twice (re-sent with another start_time) counts once, the
/// copy search keeps, because a trace start taken over a shadowed copy can
/// fall outside the live trace's start and prune it wrongly.
pub fn build_segment_stats(group: &TraceGroup, summary: &SummaryTable) -> SegmentStats {
    let spans = group.traces.iter().flat_map(|trace| trace.spans.iter());

    let mut stats = SegmentStats {
        trace_count: group.traces.len() as u64,
        span_count: 0,
        ..SegmentStats::default()
    };

    for span in spans {
        stats.span_count += 1;

        track_min_max(
            &mut stats.start_time_min,
            &mut stats.start_time_max,
            span.start_time,
        );
        track_optional_min_max(
            &mut stats.end_time_min,
            &mut stats.end_time_max,
            span.end_time,
        );

        if let Some(end_time) = span.end_time {
            let latency_ms = (end_time - span.start_time).num_milliseconds().max(0) as u64;
            track_min_max(
                &mut stats.latency_ms_min,
                &mut stats.latency_ms_max,
                latency_ms,
            );
        }

        if let Some(cost_usd) = span.cost_usd {
            track_min_max(&mut stats.cost_usd_min, &mut stats.cost_usd_max, cost_usd);
        }

        for score in &span.scores {
            track_min_max(&mut stats.score_min, &mut stats.score_max, score.value);
        }
    }

    fill_trace_starts(&mut stats, summary);
    fill_pruning_sets(&mut stats, summary);
    stats
}

/// Fills the statistics a segment's summary table gives: trace start bounds
/// and the pruning sets. Used when a summary is built for a segment written
/// before summaries existed.
pub fn fill_summary_stats(stats: &mut SegmentStats, summary: &SummaryTable) {
    fill_trace_starts(stats, summary);
    fill_pruning_sets(stats, summary);
}

/// Min and max trace start over the segment's traces (a trace's start is the
/// min start_time of its live spans in this segment).
fn fill_trace_starts(stats: &mut SegmentStats, summary: &SummaryTable) {
    for start in &summary.traces.start_ns {
        track_min_max(
            &mut stats.trace_start_min,
            &mut stats.trace_start_max,
            DateTime::from_timestamp_nanos(*start),
        );
    }
}

/// Distinct values for pruning, dropped to "unknown" past the bound.
#[derive(Default)]
struct PruningSet {
    values: BTreeSet<String>,
    overflow: bool,
}

impl PruningSet {
    fn insert(&mut self, value: &str) {
        if self.overflow || self.values.contains(value) {
            return;
        }
        if self.values.len() >= MAX_PRUNING_SET_VALUES {
            self.overflow = true;
            self.values.clear();
            return;
        }
        self.values.insert(value.to_string());
    }

    fn finish(self) -> Option<Vec<String>> {
        (!self.overflow).then(|| self.values.into_iter().collect())
    }
}

/// Sets of live span models, statuses, span types, tags and score names.
fn fill_pruning_sets(stats: &mut SegmentStats, summary: &SummaryTable) {
    let mut models = PruningSet::default();
    let mut statuses = PruningSet::default();
    let mut span_types = PruningSet::default();
    let mut tags = PruningSet::default();
    let mut score_names = PruningSet::default();
    let (dict, spans) = (&summary.dict, &summary.spans);

    for span in summary.traces.spans.values() {
        let index = *span as usize;
        if let Some(model) = spans.model.get(index).filter(|model| **model != NO_ID) {
            models.insert(dict.get(*model));
        }
        if let Some(status) = spans.status.get(index) {
            statuses.insert(status.as_str());
        }
        if let Some(span_type) = spans.span_type.get(index) {
            span_types.insert(dict.get(*span_type));
        }
        for tag in spans.tags.get(index) {
            tags.insert(dict.get(*tag));
        }
        for (name, _) in spans.scores.get(index) {
            score_names.insert(dict.get(*name));
        }
    }

    stats.models = models.finish();
    stats.statuses = statuses.finish();
    stats.span_types = span_types.finish();
    stats.tags = tags.finish();
    stats.score_names = score_names.finish();
}

/// Updates a numeric min/max pair.
fn track_min_max<T: PartialOrd + Copy>(min: &mut Option<T>, max: &mut Option<T>, value: T) {
    if min.as_ref().is_none_or(|current| value < *current) {
        *min = Some(value);
    }
    if max.as_ref().is_none_or(|current| value > *current) {
        *max = Some(value);
    }
}

/// Updates an optional min/max pair, skipping missing values.
fn track_optional_min_max<T: PartialOrd + Copy>(
    min: &mut Option<T>,
    max: &mut Option<T>,
    value: Option<T>,
) {
    if let Some(value) = value {
        track_min_max(min, max, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use tracelake_core::{EvalScore, Span, SpanStatus, SpanType};

    fn make_span(
        trace_id: &str,
        span_id: &str,
        seconds: u32,
        duration_ms: Option<i64>,
        cost_usd: Option<f64>,
        score: Option<f64>,
    ) -> Span {
        let start_time = Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, seconds).unwrap();
        Span {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            span_type: SpanType::Llm,
            name: span_id.to_string(),
            start_time,
            end_time: duration_ms.map(|ms| start_time + chrono::Duration::milliseconds(ms)),
            status: SpanStatus::Ok,
            attributes: serde_json::Value::Null,
            input: None,
            output: None,
            tokens: None,
            cost_usd,
            model: None,
            provider: None,
            error: None,
            tags: Vec::new(),
            scores: match score {
                Some(value) => vec![EvalScore {
                    name: "quality".to_string(),
                    value,
                }],
                None => Vec::new(),
            },
        }
    }

    fn group_of(spans: Vec<Span>) -> TraceGroup {
        TraceGroup {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            traces: vec![tracelake_core::Trace {
                tenant_id: "tenant-1".to_string(),
                namespace: "default".to_string(),
                trace_id: "trace-1".to_string(),
                spans,
            }],
        }
    }

    fn stats_of(group: &TraceGroup) -> SegmentStats {
        let summary = SummaryTable::from_traces(&group.traces).expect("summary builds");
        build_segment_stats(group, &summary)
    }

    #[test]
    fn trace_starts_and_sets_ignore_a_shadowed_duplicate() {
        // One span_id stored under two keys (re-sent with another start).
        // Key order puts the earlier copy first, so the later row is the
        // live one, as in search and GET.
        let mut shadowed = make_span("trace-1", "a", 1, Some(5), None, None);
        shadowed.model = Some("old-model".to_string());
        shadowed.status = SpanStatus::Error;
        let live = make_span("trace-1", "a", 5, Some(5), None, None);

        let stats = stats_of(&group_of(vec![shadowed, live]));

        let live_start = Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 5).unwrap();
        assert_eq!(stats.trace_start_min, Some(live_start));
        assert_eq!(stats.trace_start_max, Some(live_start));
        assert_eq!(stats.models, Some(Vec::new()));
        assert_eq!(stats.statuses, Some(vec!["ok".to_string()]));
        // Span bounds cover every stored row, a superset of the live spans.
        assert_eq!(
            stats.start_time_min,
            Some(Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 1).unwrap())
        );
        assert_eq!(stats.start_time_max, Some(live_start));
    }

    #[test]
    fn stats_track_exact_min_max_and_counts() {
        let spans = vec![
            make_span("trace-1", "a", 10, Some(100), Some(0.5), Some(0.8)),
            make_span("trace-1", "b", 5, Some(5_000), Some(0.001), Some(0.2)),
            make_span("trace-1", "c", 20, None, None, None),
        ];

        let stats = stats_of(&group_of(spans));

        assert_eq!(stats.trace_count, 1);
        assert_eq!(stats.span_count, 3);
        assert_eq!(
            stats.start_time_min,
            Some(Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 5).unwrap())
        );
        assert_eq!(
            stats.start_time_max,
            Some(Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 20).unwrap())
        );
        assert_eq!(
            stats.end_time_max,
            Some(
                Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 10).unwrap()
                    + chrono::Duration::milliseconds(100)
            )
        );
        assert_eq!(stats.latency_ms_min, Some(100));
        assert_eq!(stats.latency_ms_max, Some(5_000));
        assert_eq!(stats.cost_usd_min, Some(0.001));
        assert_eq!(stats.cost_usd_max, Some(0.5));
        assert_eq!(stats.score_min, Some(0.2));
        assert_eq!(stats.score_max, Some(0.8));
    }

    #[test]
    fn stats_record_trace_starts_and_pruning_sets() {
        let mut a = make_span("trace-1", "a", 10, Some(100), None, Some(0.5));
        a.model = Some("gpt-4o".to_string());
        a.tags = vec!["prod".to_string(), "beta".to_string()];
        let mut b = make_span("trace-1", "b", 5, None, None, None);
        b.status = SpanStatus::Timeout;
        b.span_type = SpanType::Custom("step".to_string());
        let mut group = group_of(vec![a, b]);
        let mut other = group.traces[0].clone();
        other.trace_id = "trace-2".to_string();
        other.spans = vec![make_span("trace-2", "c", 30, None, None, None)];
        other.spans[0].trace_id = "trace-2".to_string();
        group.traces.push(other);

        let stats = stats_of(&group);

        let strings = |values: &[&str]| Some(values.iter().map(|v| v.to_string()).collect());
        assert_eq!(
            stats.trace_start_min,
            Some(Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 5).unwrap())
        );
        assert_eq!(
            stats.trace_start_max,
            Some(Utc.with_ymd_and_hms(2026, 6, 16, 10, 0, 30).unwrap())
        );
        assert_eq!(stats.models, strings(&["gpt-4o"]));
        assert_eq!(stats.statuses, strings(&["ok", "timeout"]));
        assert_eq!(stats.span_types, strings(&["custom:step", "llm"]));
        assert_eq!(stats.tags, strings(&["beta", "prod"]));
        assert_eq!(stats.score_names, strings(&["quality"]));
    }

    #[test]
    fn a_pruning_set_past_the_bound_is_unknown() {
        let spans = (0..=MAX_PRUNING_SET_VALUES)
            .map(|index| {
                let mut span = make_span("trace-1", &format!("s{index}"), 1, None, None, None);
                span.model = Some(format!("model-{index}"));
                span
            })
            .collect();

        let stats = stats_of(&group_of(spans));

        assert_eq!(stats.models, None);
        assert_eq!(stats.statuses, Some(vec!["ok".to_string()]));
    }

    #[test]
    fn empty_group_leaves_ranges_unset() {
        let group = TraceGroup {
            tenant_id: "tenant-1".to_string(),
            namespace: "default".to_string(),
            traces: Vec::new(),
        };

        let stats = stats_of(&group);

        let no_values = Some(Vec::new());
        assert_eq!(
            stats,
            SegmentStats {
                models: no_values.clone(),
                statuses: no_values.clone(),
                span_types: no_values.clone(),
                tags: no_values.clone(),
                score_names: no_values,
                ..SegmentStats::default()
            }
        );
        assert!(stats.start_time_min.is_none());
        assert_eq!(stats.span_count, 0);
    }
}
