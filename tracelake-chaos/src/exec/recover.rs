//! What happens after a death of the server, and after a request was
//! abandoned: the restart, settling the request in doubt, and the self-test's
//! deliberate damage.

use super::*;

/// Trace and span numbers of planted unreadable spans: far above any number
/// a plan uses.
const UNREADABLE_NO: u32 = u32::MAX;

impl Exec<'_> {
    pub(super) async fn recover(&mut self, cut: Option<Cut>) -> Result<(), Stop> {
        // The compaction left in flight died with the server.
        if let Some(handle) = self.background.take() {
            let _ = tokio::time::timeout(CUT_REQUEST_WAIT, handle).await;
        }
        let recovery = self.recovery();
        self.deaths_seen += 1;
        // The self-test's damage stands for what a storage bug leaves
        // behind at a death, so it is done before the look at the disk.
        self.damage_on_purpose(false)?;
        self.pass_cut = self.pass_was_cut();
        self.check_disk_while_down().await?;
        let planted = recovery.plant_unreadable && !self.settings.lacks.unreadable_spans;
        if planted {
            self.plant_unreadable().await?;
        }
        if let Some(wait_ms) = recovery.startup_kill_ms {
            self.kill_during_start_up(wait_ms).await?;
        }
        self.damage_on_purpose(true)?;
        self.start_server(None)?;
        if self.wait_ready().await.is_err() {
            if planted {
                // Named for what it most likely is, beside the availability
                // failure the wait has recorded.
                self.outcome.violations.push(Violation::general(
                    Invariant::UnreadableSpans,
                    "the server did not come back on a hot store in which an unreadable span value had just been planted".to_string(),
                ));
            }
            return Err(Stop);
        }
        self.outcome.stats.restarts += 1;
        if let Some(cut) = &cut {
            self.settle(cut).await?;
        }
        if !matches!(self.verify(false).await?, Flow::Alive) {
            return Err(self.fail_availability(
                "the server died during the check after a restart".to_string(),
            ));
        }
        // A run that ends quietly sends nothing after its last death.
        if recovery.resend
            && !self.quiet()
            && let Some(cut) = cut
        {
            self.resend(cut).await?;
        }
        Ok(())
    }

    /// Does the self-test's damage, if this run has any to do at this
    /// moment: `late` is after the look at the disk, just before the
    /// restart.
    fn damage_on_purpose(&mut self, late: bool) -> Result<(), Stop> {
        let Some(sabotage) = self.settings.sabotage else {
            return Ok(());
        };
        self.sabotage(sabotage, late).map_err(|error| {
            self.fail(Violation::general(
                Invariant::Harness,
                format!("the self-test could not damage the data directory: {error}"),
            ))
        })
    }

    /// Starts the server and kills it again after `wait_ms`, while it is
    /// still loading its hot store or cleaning up after the last death.
    async fn kill_during_start_up(&mut self, wait_ms: u64) -> Result<(), Stop> {
        self.start_server(None)?;
        tokio::time::sleep(Duration::from_millis(wait_ms)).await;
        let port_taken = self.server_exit().is_some()
            && log_since(&self.log_path, self.log_offset).contains(PORT_TAKEN_LOG);
        if port_taken {
            // Not a start-up to kill; the restart that follows finds
            // another port.
            self.server = None;
            return Ok(());
        }
        self.kill_server(Death {
            step: None,
            during: format!("start-up, {wait_ms} ms after the restart"),
            cause: "kill -9 by the harness".to_string(),
            delay_us: Some(wait_ms * 1_000),
            request: "none".to_string(),
        })?;
        self.outcome.stats.kills_at_start_up += 1;
        self.check_disk_while_down().await
    }

    /// Whether the disk shows a compaction pass that the death cut off,
    /// whoever had started the pass: a file under a staged name or a
    /// manifest temporary file, or a manifest that still lists hot
    /// deletions to do. All three are removed or finished when a server
    /// starts, so what is there was left by the process that just died.
    /// Read while the server is down. This is a lower bound: a pass cut
    /// before it wrote its first file, or while it removed the files of
    /// segments it had replaced, is not seen.
    fn pass_was_cut(&self) -> bool {
        let Ok(namespaces) = namespace_dirs(&self.data_dir) else {
            return false;
        };
        namespaces.iter().any(|namespace| {
            let check = check_namespace_dir(&self.data_dir, namespace, None);
            let dir = manifest::namespace_dir(&self.data_dir, namespace);
            let in_progress = unreferenced_files(&dir, &check.referenced, SystemTime::now())
                .is_ok_and(|files| {
                    files.iter().any(|file| {
                        matches!(
                            file.class,
                            manifest::FileClass::Staged | manifest::FileClass::ManifestTemp
                        )
                    })
                });
            in_progress || !check.hot_deletes_pending.is_empty()
        })
    }

    /// Invariant d at the moment it matters most: the server is dead, and
    /// what lies on disk is what the restart will find. Every manifest
    /// must parse, and every file it names must be there, whole. Looking
    /// now, and not through the restarted server, also means that a server
    /// which cannot start on a broken manifest is reported for the
    /// manifest, and that no later compaction pass has replaced it.
    async fn check_disk_while_down(&mut self) -> Result<(), Stop> {
        let violations = self.disk_checks(false).await;
        if violations.is_empty() {
            return Ok(());
        }
        for violation in &violations {
            self.event(&format!(
                "VIOLATION {:?} with the server down: {}",
                violation.invariant, violation.detail
            ));
        }
        self.outcome.violations.extend(violations);
        Err(Stop)
    }

    /// Plants two unreadable span values in the hot store while the server
    /// is down: one inside a live trace, which must go on showing exactly
    /// its readable spans, and one in a trace of its own, which must answer
    /// 404 and be neither listed nor counted.
    async fn plant_unreadable(&mut self) -> Result<(), Stop> {
        let serial = self.deaths_seen as u32;
        let span_id = crate::spans::span_id(UNREADABLE_NO, serial);
        let mut planted = Vec::new();
        let inside = self
            .models
            .iter()
            .find_map(|model| Some((model.namespace.clone(), model.live.keys().next()?.clone())));
        if let Some((namespace, trace_id)) = inside {
            planted.push(Planted {
                namespace,
                trace_id,
                span_id: span_id.clone(),
            });
        }
        let alone = crate::spans::trace_id(self.plan.seed, 0, UNREADABLE_NO - serial);
        self.models[0].sent.insert(alone.clone());
        planted.push(Planted {
            namespace: self.plan.namespaces[0].clone(),
            trace_id: alone,
            span_id,
        });

        let (exe, data_dir, list) = (self.harness_path(), self.data_dir.clone(), planted.clone());
        let done = tokio::task::spawn_blocking(move || crate::plant::plant(&exe, &data_dir, &list))
            .await
            .unwrap_or_else(|error| Err(error.to_string()));
        if let Err(problem) = done {
            return Err(self.fail(Violation::general(
                Invariant::Harness,
                format!("an unreadable span could not be planted: {problem}"),
            )));
        }
        for entry in &planted {
            self.event(&format!(
                "planted an unreadable span value: {} trace {} span {}",
                entry.namespace.path(),
                entry.trace_id,
                entry.span_id
            ));
        }
        self.outcome.stats.unreadable_spans_planted += planted.len() as u64;
        self.planted.extend(planted);
        Ok(())
    }

    /// At the end of a run that planted unreadable spans: with the server
    /// stopped, every planted value must be in the hot store's quarantine,
    /// byte for byte. The server may set such a value aside; it must not
    /// destroy it.
    pub(super) async fn check_quarantine(&mut self) -> Result<(), Stop> {
        if self.planted.is_empty() {
            return Ok(());
        }
        // Dropping the process kills it; the look below opens its store.
        self.server = None;
        let (exe, data_dir) = (self.harness_path(), self.data_dir.clone());
        let listed =
            tokio::task::spawn_blocking(move || crate::plant::quarantined(&exe, &data_dir))
                .await
                .unwrap_or_else(|error| Err(error.to_string()));
        let missing = listed
            .and_then(|quarantine| {
                crate::plant::missing_from_quarantine(&self.planted, &quarantine)
                    .map(|missing| missing.into_iter().cloned().collect::<Vec<Planted>>())
            })
            .map_err(|problem| {
                self.fail(Violation::general(
                    Invariant::Harness,
                    format!("the quarantine could not be read: {problem}"),
                ))
            })?;
        if missing.is_empty() {
            self.event("every planted unreadable value is in the quarantine");
            return Ok(());
        }
        for entry in &missing {
            let violation = Violation::of_span(
                Invariant::UnreadableSpans,
                &entry.namespace,
                &entry.trace_id,
                &entry.span_id,
                "the unreadable value planted under this span's key is not in the quarantine with its bytes",
            );
            self.outcome.violations.push(violation);
        }
        Err(Stop)
    }

    pub(super) fn recovery(&self) -> Recovery {
        let recoveries = &self.plan.recoveries;
        recoveries
            .get(self.deaths_seen.min(recoveries.len().saturating_sub(1)))
            .cloned()
            .unwrap_or(Recovery {
                resend: false,
                startup_kill_ms: None,
                plant_unreadable: false,
            })
    }

    /// Reads the traces an in-doubt request touched, twice, and adopts what
    /// they show. Two reads that differ, with no write between them, are a
    /// violation of their own: the outcome must be settled once and for all.
    pub(super) async fn settle(&mut self, cut: &Cut) -> Result<(), Stop> {
        let namespace = cut.in_doubt.namespace();
        let ids = cut.in_doubt.traces();
        let first = self.settle_read(namespace, &ids).await?;
        tokio::time::sleep(SECOND_LOOK_PAUSE).await;
        let second = self.settle_read(namespace, &ids).await?;
        self.same_reads(namespace, &ids, &first, &second)?;
        // "Not stored" is what a read that raced a compaction pass shows
        // too, so it is only believed when a third read agrees.
        let preview = self.models[namespace]
            .clone()
            .settle(&cut.in_doubt, &second);
        if preview.not_applied > 0 {
            tokio::time::sleep(SECOND_LOOK_PAUSE).await;
            let third = self.settle_read(namespace, &ids).await?;
            self.same_reads(namespace, &ids, &second, &third)?;
        }
        let settled = self.models[namespace].settle(&cut.in_doubt, &second);
        self.event(&format!(
            "in-doubt {}: took effect on {}, not on {}",
            cut.request.label(),
            settled.applied,
            settled.not_applied
        ));
        if settled.applied > 0 {
            self.outcome.stats.in_doubt_took_effect += 1;
        } else {
            self.outcome.stats.in_doubt_had_no_effect += 1;
        }
        if settled.violations.is_empty() {
            return Ok(());
        }
        self.outcome.violations.extend(settled.violations);
        Err(Stop)
    }

    pub(super) async fn settle_read(
        &mut self,
        namespace: usize,
        ids: &BTreeSet<String>,
    ) -> Result<BTreeMap<String, Fetched>, Stop> {
        match self.fetch_traces(namespace, ids).await? {
            Some(fetched) => Ok(fetched),
            None => Err(self.fail_availability(
                "the server died while an in-doubt request was being settled".to_string(),
            )),
        }
    }

    /// Two reads of the same traces with no write between them must agree.
    pub(super) fn same_reads(
        &mut self,
        namespace: usize,
        ids: &BTreeSet<String>,
        earlier: &BTreeMap<String, Fetched>,
        later: &BTreeMap<String, Fetched>,
    ) -> Result<(), Stop> {
        let Some(trace_id) = ids
            .iter()
            .find(|trace_id| earlier.get(*trace_id) != later.get(*trace_id))
        else {
            return Ok(());
        };
        let spans = |read: &BTreeMap<String, Fetched>| {
            read.get(trace_id)
                .map_or(0, |fetched| fetched.spans().len())
        };
        let violation = Violation::of_trace(
            Invariant::InDoubt,
            &self.plan.namespaces[namespace],
            trace_id,
            format!(
                "two fetches {} ms apart, with no write between them, differ while an in-doubt request was being settled: the first returned {} spans, the second {}{}",
                SECOND_LOOK_PAUSE.as_millis(),
                spans(earlier),
                spans(later),
                if spans(earlier) == spans(later) {
                    ", with other contents"
                } else {
                    ""
                },
            ),
        );
        Err(self.fail(violation))
    }

    /// Sends the request a death cut off again, as a retrying client would.
    pub(super) async fn resend(&mut self, mut cut: Cut) -> Result<(), Stop> {
        self.event(&format!("sending {} again", cut.request.label()));
        // What retention must delete is decided by the state it meets now.
        if let InDoubt::Retention {
            namespace, before, ..
        } = &cut.in_doubt
        {
            cut = self.retention_cut(*namespace, *before);
        }
        match self
            .send_plain(&cut.request, None, "the repeat of a cut-off request")
            .await?
        {
            Sent::Answered(reply) | Sent::AnsweredThenDied(reply) => self.apply(&cut, &reply).await,
            Sent::Died { .. } | Sent::Abandoned { .. } => Err(self.fail_availability(
                "the server died during the repeat of a cut-off request".to_string(),
            )),
        }
    }
}
