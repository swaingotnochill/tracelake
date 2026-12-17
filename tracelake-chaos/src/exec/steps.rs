//! The steps of a plan: writes, deletes, retention, and compaction, and what
//! an answer to each does to the model.

use super::*;

impl Exec<'_> {
    pub(super) async fn step(
        &mut self,
        index: usize,
        interrupt: Option<Interrupt>,
    ) -> Result<Flow, Stop> {
        let plan = self.plan;
        let step = &plan.steps[index];
        let label = step.label();
        self.event(&format!("step {index}: {label}"));
        match step {
            Step::Write {
                namespace,
                route,
                spans,
                ..
            } => {
                self.write(index, *namespace, *route, spans, interrupt, &label)
                    .await
            }
            Step::Compact { wait: true } => self.compact(index, interrupt, &label).await,
            Step::Compact { wait: false } => self.compact_in_flight(interrupt, &label).await,
            Step::Delete {
                namespace,
                trace_id,
            } => {
                self.delete(index, *namespace, trace_id, interrupt, &label)
                    .await
            }
            Step::Retention { namespace, before } => {
                self.retention(index, *namespace, *before, interrupt, &label)
                    .await
            }
            Step::Verify => match interrupt {
                Some(Interrupt::Kill(kill)) => self.kill_idle(kill, &label).await,
                _ => self.verify(false).await,
            },
        }
    }

    /// A planned kill on a step that sends nothing to be cut off: the server
    /// is killed after the delay, idle or busy with work left in flight.
    pub(super) async fn kill_idle(
        &mut self,
        kill: PlannedKill,
        during: &str,
    ) -> Result<Flow, Stop> {
        tokio::time::sleep(Duration::from_micros(kill.delay_us)).await;
        self.kill_server(Death {
            step: Some(kill.step),
            during: during.to_string(),
            cause: "kill -9 by the harness".to_string(),
            delay_us: Some(kill.delay_us),
            request: "none".to_string(),
        })?;
        Ok(Flow::Died(None))
    }

    pub(super) async fn write(
        &mut self,
        index: usize,
        namespace: usize,
        route: Route,
        planned: &[tracelake_core::Span],
        interrupt: Option<Interrupt>,
        label: &str,
    ) -> Result<Flow, Stop> {
        // A trace the model holds as deleted is never written again: a later
        // write of a deleted id is a new write that may legitimately show up.
        let spans = self.models[namespace].writable(planned);
        if spans.is_empty() {
            self.event("skipped: every trace of the batch has been deleted");
            return match interrupt {
                Some(Interrupt::Kill(kill)) => self.kill_idle(kill, label).await,
                _ => Ok(Flow::Alive),
            };
        }
        let request = match route {
            Route::Json => Request::post_spans(&spans),
            Route::Otlp { encoding, gzip } => {
                Request::export(&spans, encoding, gzip).map_err(|error| {
                    self.fail(Violation::general(Invariant::Harness, error.to_string()))
                })?
            }
        };
        let cut = Cut {
            in_doubt: InDoubt::Write {
                namespace,
                family: route.family(),
                spans,
            },
            request,
            route: Some(route),
        };
        self.send_cut(cut, interrupt, Some(index), label).await
    }

    pub(super) async fn delete(
        &mut self,
        index: usize,
        namespace: usize,
        trace_id: &str,
        interrupt: Option<Interrupt>,
        label: &str,
    ) -> Result<Flow, Stop> {
        let cut = Cut {
            in_doubt: InDoubt::Delete {
                namespace,
                trace_id: trace_id.to_string(),
            },
            request: Request::delete_trace(&self.plan.namespaces[namespace], trace_id),
            route: None,
        };
        self.send_cut(cut, interrupt, Some(index), label).await
    }

    pub(super) async fn retention(
        &mut self,
        index: usize,
        namespace: usize,
        before: chrono::DateTime<chrono::Utc>,
        interrupt: Option<Interrupt>,
        label: &str,
    ) -> Result<Flow, Stop> {
        let cut = self.retention_cut(namespace, before);
        self.send_cut(cut, interrupt, Some(index), label).await
    }

    /// A retention request and what it must delete, judged by the model as
    /// it is now: the live traces whose latest span starts before the
    /// cutoff, all of them or none. For a server whose retention only sees
    /// hot spans that cannot be predicted: any live trace may go.
    pub(super) fn retention_cut(
        &self,
        namespace: usize,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Cut {
        let model = &self.models[namespace];
        let predictable = !self.settings.lacks.full_retention;
        Cut {
            in_doubt: InDoubt::Retention {
                namespace,
                before,
                candidates: if predictable {
                    model.retention_candidates(before)
                } else {
                    model.live.keys().cloned().collect()
                },
                atomic: predictable,
            },
            request: Request::retention(&self.plan.namespaces[namespace], before),
            route: None,
        }
    }

    /// Sends a request that changes content. An answer is applied to the
    /// model; a death before the answer leaves the request in doubt.
    pub(super) async fn send_cut(
        &mut self,
        cut: Cut,
        interrupt: Option<Interrupt>,
        step: Option<usize>,
        label: &str,
    ) -> Result<Flow, Stop> {
        match self.send(&cut.request, interrupt, step, label).await? {
            Sent::Answered(reply) => {
                self.apply(&cut, &reply).await?;
                Ok(Flow::Alive)
            }
            // What an unpredictable retention run did must be read back,
            // which has to wait for the restart.
            Sent::AnsweredThenDied(_)
                if matches!(cut.in_doubt, InDoubt::Retention { atomic: false, .. }) =>
            {
                Ok(Flow::Died(Some(cut)))
            }
            Sent::AnsweredThenDied(reply) => {
                self.apply_offline(&cut, &reply)?;
                Ok(Flow::Died(None))
            }
            Sent::Died { in_doubt: true } => {
                self.outcome.stats.in_doubt_requests += 1;
                self.event("the request is in doubt");
                Ok(Flow::Died(Some(cut)))
            }
            Sent::Died { in_doubt: false } => Ok(Flow::Died(None)),
            Sent::Abandoned { resend } => {
                self.outcome.stats.in_doubt_requests += 1;
                Ok(Flow::Abandoned(Some(cut), resend))
            }
        }
    }

    /// Settles a request the harness abandoned on a running server: after a
    /// pause in which the server drops the request's work, the traces it
    /// touched are read and what they show is adopted, exactly as after a
    /// kill. From then on the outcome is fixed: a span that is absent now
    /// must not appear after a later restart.
    pub(super) async fn settle_abandoned(
        &mut self,
        cut: Option<Cut>,
        resend: bool,
    ) -> Result<(), Stop> {
        let Some(cut) = cut else {
            return Ok(());
        };
        tokio::time::sleep(ABANDON_PAUSE).await;
        self.settle(&cut).await?;
        if resend {
            self.resend(cut).await?;
        }
        Ok(())
    }

    /// Applies an acknowledged request to the model.
    pub(super) async fn apply(&mut self, cut: &Cut, reply: &Reply) -> Result<(), Stop> {
        if let InDoubt::Retention {
            namespace,
            atomic: false,
            ..
        } = &cut.in_doubt
        {
            return self
                .apply_unpredictable_retention(*namespace, reply, &cut.request)
                .await;
        }
        self.apply_offline(cut, reply)
    }

    /// Applies an acknowledged request to the model without reading from
    /// the server (which may be dead by now).
    pub(super) fn apply_offline(&mut self, cut: &Cut, reply: &Reply) -> Result<(), Stop> {
        let request = &cut.request;
        if reply.status != 200 {
            return Err(self.fail(Violation::general(
                Invariant::Availability,
                format!(
                    "{} was refused with {}: {}",
                    request.label(),
                    reply.status,
                    reply.text()
                ),
            )));
        }
        match &cut.in_doubt {
            InDoubt::Write {
                namespace,
                family,
                spans,
            } => {
                if let Some(problem) = write_answer_problem(cut.route, spans.len(), reply) {
                    return Err(self.unreadable(request, problem));
                }
                self.models[*namespace].apply_write(spans, *family);
                self.outcome.stats.spans_acknowledged += spans.len() as u64;
            }
            InDoubt::Delete {
                namespace,
                trace_id,
            } => {
                let stored = self.models[*namespace]
                    .live
                    .get(trace_id)
                    .map_or(0, |spans| spans.len() as u64);
                if let Some(problem) = delete_answer_problem(stored, reply) {
                    return Err(self.unreadable(request, problem));
                }
                self.models[*namespace].apply_delete(trace_id);
            }
            InDoubt::Retention {
                namespace,
                candidates,
                ..
            } => self.apply_retention(*namespace, candidates, request, reply)?,
        }
        Ok(())
    }

    /// An acknowledged retention run must report exactly the traces the
    /// harness expected it to delete; those are gone from then on.
    fn apply_retention(
        &mut self,
        namespace: usize,
        candidates: &[String],
        request: &Request,
        reply: &Reply,
    ) -> Result<(), Stop> {
        let deleted = deleted_traces(reply);
        if deleted != Ok(candidates.len() as u64) {
            let namespace = &self.plan.namespaces[namespace];
            return Err(self.fail(Violation::of_namespace(
                Invariant::Retention,
                namespace,
                format!(
                    "{} answered deleted_traces {deleted:?}; {} live traces have their latest span before the cutoff (first: {:?})",
                    request.label(),
                    candidates.len(),
                    candidates.first()
                ),
            )));
        }
        for trace_id in candidates {
            self.models[namespace].apply_delete(trace_id);
        }
        Ok(())
    }

    /// Retention on a server that only sees traces with hot spans. Such a
    /// server judges a trace by its hot spans alone, so it may spare a trace
    /// whose spans are all compacted and take one whose latest span is
    /// compacted and whose hot span is old: which live traces it deleted is
    /// read back. The answer's count must match what is found gone.
    pub(super) async fn apply_unpredictable_retention(
        &mut self,
        namespace: usize,
        reply: &Reply,
        request: &Request,
    ) -> Result<(), Stop> {
        let deleted = match deleted_traces(reply) {
            Ok(deleted) if reply.status == 200 => deleted,
            other => return Err(self.unreadable(request, format!("{other:?}"))),
        };
        let ids: BTreeSet<String> = self.models[namespace].live.keys().cloned().collect();
        let Some(fetched) = self.fetch_traces(namespace, &ids).await? else {
            return Ok(());
        };
        let gone: Vec<&String> = ids
            .iter()
            .filter(|trace_id| matches!(fetched.get(*trace_id), Some(Fetched::Missing)))
            .collect();
        if gone.len() as u64 != deleted {
            let namespace = &self.plan.namespaces[namespace];
            return Err(self.fail(Violation::of_namespace(
                Invariant::Retention,
                namespace,
                format!(
                    "{} answered deleted_traces {deleted}, but {} live traces are gone after it",
                    request.label(),
                    gone.len()
                ),
            )));
        }
        for trace_id in gone {
            self.models[namespace].apply_delete(trace_id);
        }
        Ok(())
    }

    pub(super) async fn compact(
        &mut self,
        index: usize,
        interrupt: Option<Interrupt>,
        label: &str,
    ) -> Result<Flow, Stop> {
        match self
            .send(&Request::compact(), interrupt, Some(index), label)
            .await?
        {
            Sent::Answered(reply) => {
                self.compacted_segments(&reply)?;
                Ok(Flow::Alive)
            }
            // Compaction changes no content, so nothing is in doubt.
            Sent::AnsweredThenDied(_) | Sent::Died { .. } => Ok(Flow::Died(None)),
            // An abandoned pass goes on in the server, like one the plan
            // leaves in flight; it changes no content.
            Sent::Abandoned { .. } => Ok(Flow::Abandoned(None, false)),
        }
    }

    /// Number of span segments a compaction answer lists.
    pub(super) fn compacted_segments(&mut self, reply: &Reply) -> Result<usize, Stop> {
        let segments = reply
            .json()
            .ok()
            .filter(|_| reply.status == 200)
            .and_then(|body| body["segments"].as_array().map(Vec::len));
        segments.ok_or_else(|| {
            self.unreadable(
                &Request::compact(),
                format!("status {}: {}", reply.status, reply.text()),
            )
        })
    }

    /// Starts a compaction and goes on without reading its answer, so that
    /// the next steps run while it is under way.
    pub(super) async fn compact_in_flight(
        &mut self,
        interrupt: Option<Interrupt>,
        label: &str,
    ) -> Result<Flow, Stop> {
        if let Flow::Died(cut) = self.join_background().await? {
            return Ok(Flow::Died(cut));
        }
        self.outcome.stats.requests += 1;
        let client = self.client.clone();
        self.background = Some(tokio::spawn(async move {
            client.send(&Request::compact()).await
        }));
        match interrupt {
            Some(Interrupt::Kill(kill)) => self.kill_idle(kill, label).await,
            _ => Ok(Flow::Alive),
        }
    }

    /// Waits for a compaction left in flight. A 503 is a documented refusal
    /// (the manifest lease of a killed server has not run out); its work is
    /// left to the next pass.
    pub(super) async fn join_background(&mut self) -> Result<Flow, Stop> {
        let Some(handle) = self.background.take() else {
            return Ok(Flow::Alive);
        };
        match handle.await {
            Ok(Ok(reply)) if reply.status >= 500 && reply.status != 503 => {
                Err(self.fail_availability(format!(
                    "POST /v1/compact left in flight was answered {}: {}",
                    reply.status,
                    reply.text()
                )))
            }
            Ok(Ok(_)) => Ok(Flow::Alive),
            Ok(Err(error)) => match self.await_death().await {
                Some(status) => {
                    self.accept_own_death(status, None, "POST /v1/compact left in flight")?;
                    Ok(Flow::Died(None))
                }
                None => Err(self.fail_availability(format!(
                    "POST /v1/compact left in flight got no answer while the server process is alive: {error}"
                ))),
            },
            Err(_) => Ok(Flow::Alive),
        }
    }
}

/// What is wrong with a 200 answer to a write of `spans` valid spans, if
/// anything: `POST /v1/spans` must report all of them written, an OTLP
/// export must reject none.
fn write_answer_problem(route: Option<Route>, spans: usize, reply: &Reply) -> Option<String> {
    match route {
        Some(Route::Otlp { encoding, .. }) => {
            match crate::otlp::rejected_spans(encoding, &reply.body) {
                Ok(0) => None,
                Ok(rejected) => Some(format!(
                    "the export rejected {rejected} of {spans} valid spans: {}",
                    reply.text()
                )),
                Err(problem) => Some(problem),
            }
        }
        _ => match reply.json() {
            Ok(body) if body["written"] == serde_json::json!(spans) => None,
            Ok(body) => Some(format!("answered {body} for {spans} spans")),
            Err(problem) => Some(problem),
        },
    }
}

/// What is wrong with a 200 answer to the delete of a trace that has
/// `stored` spans, if anything. The answer counts the hot spans removed,
/// which is at most every span of the trace.
fn delete_answer_problem(stored: u64, reply: &Reply) -> Option<String> {
    match reply.json().map(|body| body["deleted_spans"].as_u64()) {
        Ok(Some(deleted)) if deleted <= stored => None,
        Ok(other) => Some(format!(
            "deleted_spans is {other:?} for a trace of {stored} spans"
        )),
        Err(problem) => Some(problem),
    }
}

/// The number of traces a retention run says it deleted.
fn deleted_traces(reply: &Reply) -> Result<u64, String> {
    reply.json()?["deleted_traces"]
        .as_u64()
        .ok_or_else(|| format!("no deleted_traces in the answer: {}", reply.text()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::otlp::Encoding;

    fn reply(body: &str) -> Reply {
        Reply {
            status: 200,
            retry_after: None,
            body: body.as_bytes().to_vec(),
        }
    }

    #[test]
    fn a_json_write_must_report_every_span_written() {
        assert_eq!(
            write_answer_problem(Some(Route::Json), 3, &reply(r#"{"written":3}"#)),
            None
        );
        assert!(write_answer_problem(Some(Route::Json), 3, &reply(r#"{"written":2}"#)).is_some());
        assert!(write_answer_problem(Some(Route::Json), 3, &reply("not json")).is_some());
    }

    #[test]
    fn an_export_must_reject_no_span() {
        let route = Some(Route::Otlp {
            encoding: Encoding::Json,
            gzip: false,
        });
        assert_eq!(write_answer_problem(route, 3, &reply("{}")), None);
        let partial = r#"{"partialSuccess":{"rejectedSpans":"1","errorMessage":"x"}}"#;
        let problem = write_answer_problem(route, 3, &reply(partial)).expect("a problem");
        assert!(problem.contains("rejected 1 of 3"), "{problem}");
    }

    #[test]
    fn a_delete_cannot_remove_more_spans_than_the_trace_has() {
        assert_eq!(
            delete_answer_problem(4, &reply(r#"{"deleted_spans":4}"#)),
            None
        );
        assert_eq!(
            delete_answer_problem(4, &reply(r#"{"deleted_spans":0}"#)),
            None
        );
        assert!(delete_answer_problem(4, &reply(r#"{"deleted_spans":5}"#)).is_some());
        assert!(delete_answer_problem(4, &reply(r#"{"deleted":1}"#)).is_some());
    }

    #[test]
    fn the_retention_count_is_read_from_the_answer() {
        assert_eq!(deleted_traces(&reply(r#"{"deleted_traces":2}"#)), Ok(2));
        assert!(deleted_traces(&reply(r#"{"deleted":2}"#)).is_err());
        assert!(deleted_traces(&reply("oops")).is_err());
    }
}
