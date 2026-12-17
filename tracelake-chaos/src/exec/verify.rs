//! The checks of a run: every invariant through the API and on disk, and the
//! final settling.

use super::*;

impl Exec<'_> {
    /// Fetches traces of one namespace, a few at a time. `None` means the
    /// server died.
    pub(super) async fn fetch_traces(
        &mut self,
        namespace: usize,
        ids: &BTreeSet<String>,
    ) -> Result<Option<BTreeMap<String, Fetched>>, Stop> {
        let target = self.plan.namespaces[namespace].clone();
        let ids: Vec<&String> = ids.iter().collect();
        let mut fetched = BTreeMap::new();
        for chunk in ids.chunks(FETCHES_IN_FLIGHT) {
            let mut tasks = Vec::with_capacity(chunk.len());
            for trace_id in chunk {
                let (client, request) = (self.client.clone(), Request::fetch(&target, trace_id));
                self.outcome.stats.requests += 1;
                tasks.push(tokio::spawn(async move { client.send(&request).await }));
            }
            for (trace_id, task) in chunk.iter().zip(tasks) {
                let request = Request::fetch(&target, trace_id);
                // Anything but a plain answer goes the careful way, which
                // retries 503s and recognises a death.
                let reply = match task.await {
                    Ok(Ok(reply)) if matches!(reply.status, 200 | 404) => reply,
                    _ => match self.read(&request).await? {
                        Some(reply) => reply,
                        None => return Ok(None),
                    },
                };
                let answer = reply
                    .fetched()
                    .map_err(|problem| self.unreadable(&request, problem))?;
                fetched.insert((*trace_id).clone(), answer);
            }
        }
        Ok(Some(fetched))
    }

    /// Checks every invariant. The reads are repeated once when they find a
    /// difference, to tell a state that lasts from one a read happened to
    /// see; either fails the run. `last` adds the checks that only hold
    /// once compaction has settled.
    pub(super) async fn verify(&mut self, last: bool) -> Result<Flow, Stop> {
        self.event(if last { "final check" } else { "check" });
        let Some(mut violations) = self.read_checks(last, true).await? else {
            return Ok(Flow::Died(None));
        };
        if !violations.is_empty() {
            tokio::time::sleep(SECOND_LOOK_PAUSE).await;
            if let Some(second) = self.read_checks(last, false).await? {
                violations = classify_by_second_look(violations, second);
            }
        }
        violations.extend(self.disk_checks(last).await);
        self.outcome.stats.verifications += 1;
        if violations.is_empty() {
            return Ok(Flow::Alive);
        }
        for violation in &violations {
            self.event(&format!(
                "VIOLATION {:?}: {}",
                violation.invariant, violation.detail
            ));
        }
        self.outcome.violations.extend(violations);
        Err(Stop)
    }

    /// The checks that read through the API. `None` means the server died.
    pub(super) async fn read_checks(
        &mut self,
        last: bool,
        count: bool,
    ) -> Result<Option<Vec<Violation>>, Stop> {
        let mut violations = Vec::new();
        for index in 0..self.models.len() {
            let Some(found) = self.check_namespace(index, count, last).await? else {
                return Ok(None);
            };
            violations.extend(found);
        }
        let Some(listing) = self.read(&Request::namespaces()).await? else {
            return Ok(None);
        };
        for model in &self.models {
            match listing.namespace_span_count(&model.namespace) {
                Ok(listed) => violations.extend(check_namespace_count(
                    &model.namespace,
                    model.live_spans(),
                    listed,
                    last && !model.count_may_exceed,
                )),
                Err(problem) => return Err(self.unreadable(&Request::namespaces(), problem)),
            }
        }
        Ok(Some(violations))
    }

    /// Invariants a, b, c and e for one namespace, through fetch, search,
    /// and aggregation.
    pub(super) async fn check_namespace(
        &mut self,
        index: usize,
        count: bool,
        last: bool,
    ) -> Result<Option<Vec<Violation>>, Stop> {
        let model = self.models[index].clone();
        let namespace = &model.namespace;
        let mut violations = Vec::new();

        let absent = model.absent();
        let mut ids: BTreeSet<String> = model.live.keys().cloned().collect();
        ids.extend(absent.iter().map(|(trace_id, _)| trace_id.clone()));
        let Some(fetched) = self.fetch_traces(index, &ids).await? else {
            return Ok(None);
        };
        for (trace_id, expected) in &model.live {
            if let Some(answer) = fetched.get(trace_id) {
                violations.extend(check_trace(namespace, trace_id, expected, answer));
            }
        }
        for (trace_id, why) in &absent {
            if let Some(answer) = fetched.get(trace_id) {
                violations.extend(check_absent(namespace, trace_id, *why, answer));
            }
        }
        if count {
            self.outcome.stats.traces_verified += model.live.len() as u64;
            self.outcome.stats.spans_verified += model.live_spans();
        }

        let Some(pages) = self.search_all(namespace).await? else {
            return Ok(None);
        };
        violations.extend(check_search(
            namespace,
            &model.expected_rows(),
            &model.gone,
            &pages,
        ));

        let Some(found) = self.check_aggregates(&model, last).await? else {
            return Ok(None);
        };
        violations.extend(found);
        Ok(Some(violations))
    }

    /// Invariants b, c and e through aggregation. An aggregation is by far
    /// the most expensive request of a check, so a check in the middle of a
    /// run asks once, grouped by trace and status together, which tells the
    /// count of every trace, of every status, and of the namespace. The
    /// last check of a run asks the three questions one by one instead, so
    /// that the ungrouped and the single groupings are exercised too.
    async fn check_aggregates(
        &mut self,
        model: &NamespaceModel,
        last: bool,
    ) -> Result<Option<Vec<Violation>>, Stop> {
        let namespace = &model.namespace;
        let (per_trace, per_status) = (model.spans_per_trace(), model.spans_per_status());
        if !last {
            let Some(rows) = self.aggregate(namespace, &["trace_id", "status"]).await? else {
                return Ok(None);
            };
            let found =
                check_aggregate_pairs(namespace, &per_trace, &per_status, &model.gone, &rows);
            return Ok(Some(found));
        }
        let Some(rows) = self.aggregate(namespace, &[]).await? else {
            return Ok(None);
        };
        let mut violations = check_aggregate_total(namespace, model.live_spans(), &rows);
        for (field, expected, gone) in [
            ("trace_id", &per_trace, Some(&model.gone)),
            ("status", &per_status, None),
        ] {
            let Some(rows) = self.aggregate(namespace, &[field]).await? else {
                return Ok(None);
            };
            violations.extend(check_aggregate_groups(
                namespace, field, expected, gone, &rows,
            ));
        }
        Ok(Some(violations))
    }

    /// Sends one aggregation and reads its rows. `None` means the server
    /// died.
    async fn aggregate(
        &mut self,
        namespace: &Namespace,
        group_by: &[&str],
    ) -> Result<Option<Vec<serde_json::Value>>, Stop> {
        let request = Request::aggregate(namespace, group_by);
        let Some(reply) = self.read(&request).await? else {
            return Ok(None);
        };
        reply
            .aggregate_rows()
            .map(Some)
            .map_err(|problem| self.unreadable(&request, problem))
    }

    /// Pages a search over the whole namespace to its end.
    pub(super) async fn search_all(
        &mut self,
        namespace: &Namespace,
    ) -> Result<Option<Vec<crate::check::SearchPage>>, Stop> {
        let mut pages = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let request = Request::search(namespace, self.plan.search_page, cursor.as_deref());
            let Some(reply) = self.read(&request).await? else {
                return Ok(None);
            };
            if reply.status != 200 {
                return Err(self.unreadable(
                    &request,
                    format!("status {}: {}", reply.status, reply.text()),
                ));
            }
            let (page, next) = reply
                .search_page()
                .map_err(|problem| self.unreadable(&request, problem))?;
            pages.push(page);
            match next {
                Some(next) if pages.len() < MAX_SEARCH_PAGES => cursor = Some(next),
                Some(_) => {
                    return Err(self.unreadable(
                        &request,
                        format!("the search has not ended after {MAX_SEARCH_PAGES} pages"),
                    ));
                }
                None => return Ok(Some(pages)),
            }
        }
    }

    /// Invariant d for every namespace directory on disk, and with `last`
    /// the checks of a settled store.
    pub(super) async fn disk_checks(&mut self, last: bool) -> Vec<Violation> {
        let namespaces = match namespace_dirs(&self.data_dir) {
            Ok(namespaces) => namespaces,
            Err(error) => {
                return vec![Violation::general(
                    Invariant::Harness,
                    format!("the segments directory cannot be listed: {error}"),
                )];
            }
        };
        let mut violations = Vec::new();
        for namespace in namespaces {
            let check = self.stable_dir_check(&namespace).await;
            if let Some(generation) = check.generation {
                self.generations.insert(namespace.clone(), generation);
            }
            violations.extend(check.violations.iter().cloned());
            if last {
                violations.extend(self.settled_checks(&namespace, &check).await);
            }
        }
        violations
    }

    /// Checks a namespace directory until a check sees one manifest
    /// generation from start to end: a compaction that publishes while the
    /// files are read replaces or removes them under the check.
    pub(super) async fn stable_dir_check(&mut self, namespace: &Namespace) -> DirCheck {
        let previous = self.generations.get(namespace).copied();
        let mut check = check_namespace_dir(&self.data_dir, namespace, previous);
        for _ in 0..MANIFEST_RETRIES {
            if check.generation == check.generation_after {
                break;
            }
            tokio::time::sleep(READY_POLL).await;
            check = check_namespace_dir(&self.data_dir, namespace, previous);
        }
        check
    }

    pub(super) async fn settled_checks(
        &mut self,
        namespace: &Namespace,
        check: &DirCheck,
    ) -> Vec<Violation> {
        let gone = self
            .models
            .iter()
            .find(|model| model.namespace == *namespace)
            .map(|model| model.gone.clone())
            .unwrap_or_default();
        let mut violations = check_settled(namespace, check, &gone);
        if self.settings.lacks.orphan_cleaner {
            return violations;
        }
        // The cleaner runs after the compaction pass; give it a moment.
        let grace = Duration::from_millis(self.plan.env.orphan_grace_ms);
        let dir = manifest::namespace_dir(&self.data_dir, namespace);
        let deadline = Instant::now() + ORPHAN_PATIENCE;
        loop {
            let orphans = match unreferenced_files(&dir, &check.referenced, SystemTime::now()) {
                Ok(unreferenced) => check_no_old_orphans(namespace, &unreferenced, grace),
                Err(error) => vec![Violation::of_namespace(
                    Invariant::Harness,
                    namespace,
                    format!("the namespace directory cannot be listed: {error}"),
                )],
            };
            if orphans.is_empty() || Instant::now() > deadline {
                violations.extend(orphans);
                return violations;
            }
            tokio::time::sleep(UNAVAILABLE_POLL).await;
        }
    }

    /// The end of a run: compaction is repeated until it has nothing left
    /// to do, then everything is checked once more.
    pub(super) async fn finale(&mut self) -> Result<Flow, Stop> {
        self.event("final settling");
        if let Flow::Died(cut) = self.join_background().await? {
            return Ok(Flow::Died(cut));
        }
        let mut quiet = 0;
        for _ in 0..SETTLE_PASSES {
            if quiet == SETTLE_QUIET_PASSES {
                break;
            }
            match self
                .send_plain(&Request::compact(), None, "the final compaction")
                .await?
            {
                Sent::Answered(reply) | Sent::AnsweredThenDied(reply) => {
                    quiet = if self.compacted_segments(&reply)? == 0 {
                        quiet + 1
                    } else {
                        0
                    };
                }
                Sent::Died { .. } | Sent::Abandoned { .. } => return Ok(Flow::Died(None)),
            }
        }
        if quiet < SETTLE_QUIET_PASSES {
            return Err(self.fail(Violation::general(
                Invariant::Settled,
                format!("POST /v1/compact still writes segments after {SETTLE_PASSES} passes with no write between them"),
            )));
        }
        if !self.settings.lacks.orphan_cleaner {
            // Everything unreferenced is now older than the grace period;
            // the cleaner that follows this pass must remove it.
            let grace = Duration::from_millis(self.plan.env.orphan_grace_ms);
            tokio::time::sleep(grace + ORPHAN_MARGIN).await;
            if let Sent::Died { .. } = self
                .send_plain(&Request::compact(), None, "the final compaction")
                .await?
            {
                return Ok(Flow::Died(None));
            }
        }
        self.verify(true).await
    }
}
