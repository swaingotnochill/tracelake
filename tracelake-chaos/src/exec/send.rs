//! Sending one request and handling everything that is not an answer: the
//! documented 503s, a hang, a death of the server, and the two things a plan
//! does to a request in flight (a kill, or giving up on it).

use super::*;

impl Exec<'_> {
    /// Sends a request and handles everything that is not an answer for the
    /// caller: documented 503s are retried, an undocumented 5xx or a hang
    /// fails the run, a death of the server is reported as such.
    pub(super) async fn send(
        &mut self,
        request: &Request,
        interrupt: Option<Interrupt>,
        step: Option<usize>,
        during: &str,
    ) -> Result<Sent, Stop> {
        match interrupt {
            Some(Interrupt::Kill(kill)) => self.send_and_kill(request, kill, during).await,
            Some(Interrupt::Abandon { delay_us, resend }) => {
                self.send_and_abandon(request, delay_us, resend, step, during)
                    .await
            }
            None => self.send_plain(request, step, during).await,
        }
    }

    /// Starts a request on a task of its own and returns once `delay_us`
    /// microseconds have passed since. The async timer only counts whole
    /// milliseconds, so the last stretch is waited out by yielding in a
    /// loop: a delay of 40 microseconds is meant as that.
    async fn start_and_wait(
        &mut self,
        request: &Request,
        delay_us: u64,
    ) -> JoinHandle<Result<Reply, SendError>> {
        self.outcome.stats.requests += 1;
        let (client, owned) = (self.client.clone(), request.clone());
        let until = Instant::now() + Duration::from_micros(delay_us);
        let task = tokio::spawn(async move { client.send(&owned).await });
        let coarse = Duration::from_micros(delay_us).saturating_sub(TIMER_SLACK);
        if !coarse.is_zero() {
            tokio::time::sleep(coarse).await;
        }
        while Instant::now() < until {
            tokio::task::yield_now().await;
        }
        task
    }

    /// Sends a request and closes its connection `delay_us` microseconds
    /// later unless the answer has arrived by then, as a client does whose
    /// own timeout fired. The server keeps running. An answer that came in
    /// time counts as any other; a 503 or a failed connection is handled by
    /// sending the request the ordinary way.
    pub(super) async fn send_and_abandon(
        &mut self,
        request: &Request,
        delay_us: u64,
        resend: bool,
        step: Option<usize>,
        during: &str,
    ) -> Result<Sent, Stop> {
        let task = self.start_and_wait(request, delay_us).await;
        if task.is_finished() {
            return match task.await {
                Ok(Ok(reply)) if reply.status < 500 => Ok(Sent::Answered(reply)),
                _ => self.send_plain(request, step, during).await,
            };
        }
        // Aborting the task drops the request and with it the connection
        // it was sent on.
        task.abort();
        self.outcome.stats.abandoned_requests += 1;
        self.event(&format!(
            "abandoned {} after {delay_us} us; the server keeps running",
            request.label()
        ));
        Ok(Sent::Abandoned { resend })
    }

    /// Counts an answer 503 by the kind of its request, for the report: a
    /// write refused while a killed server's lease runs out is expected,
    /// a read or a retention run refused is not, and should be seen.
    fn count_503(&mut self, request: &Request) {
        let stats = &mut self.outcome.stats;
        let counter = match (request.method, request.path.as_str()) {
            (Method::Get, _) | (_, "/v1/traces/search" | "/v1/spans/aggregate") => {
                &mut stats.retried_503_reads
            }
            (_, "/v1/compact") => &mut stats.retried_503_compactions,
            (_, "/v1/retention") => &mut stats.retried_503_retentions,
            _ => &mut stats.retried_503_writes,
        };
        *counter += 1;
    }

    pub(super) async fn send_plain(
        &mut self,
        request: &Request,
        step: Option<usize>,
        during: &str,
    ) -> Result<Sent, Stop> {
        let patience =
            UNAVAILABLE_PATIENCE + Duration::from_millis(self.plan.env.manifest_lease_ms);
        let deadline = Instant::now() + patience;
        loop {
            self.outcome.stats.requests += 1;
            match self.client.send(request).await {
                Ok(reply) if reply.status == 503 => {
                    self.count_503(request);
                    if Instant::now() > deadline {
                        return Err(self.fail_availability(format!(
                            "{} is still answered 503 after {} s: {}",
                            request.label(),
                            patience.as_secs(),
                            reply.text()
                        )));
                    }
                    let pause = reply
                        .retry_after
                        .map_or(UNAVAILABLE_POLL, Duration::from_secs)
                        .min(UNAVAILABLE_POLL);
                    tokio::time::sleep(pause).await;
                }
                Ok(reply) if reply.status >= 500 => {
                    return Err(self.fail_availability(format!(
                        "{} was answered {}: {}",
                        request.label(),
                        reply.status,
                        reply.text()
                    )));
                }
                Ok(reply) => return Ok(Sent::Answered(reply)),
                Err(error) => {
                    let Some(status) = self.await_death().await else {
                        return Err(self.fail_availability(format!(
                            "{} got no answer while the server process is alive: {error}",
                            request.label()
                        )));
                    };
                    self.accept_own_death(status, step, during)?;
                    return Ok(Sent::Died { in_doubt: true });
                }
            }
        }
    }

    /// Sends a request and kills the server `delay_us` microseconds later,
    /// whether or not the answer has arrived.
    pub(super) async fn send_and_kill(
        &mut self,
        request: &Request,
        kill: PlannedKill,
        during: &str,
    ) -> Result<Sent, Stop> {
        let mut task = self.start_and_wait(request, kill.delay_us).await;
        let death = |request: &str| Death {
            step: Some(kill.step),
            during: during.to_string(),
            cause: "kill -9 by the harness".to_string(),
            delay_us: Some(kill.delay_us),
            request: request.to_string(),
        };
        let answer = if task.is_finished() {
            match (&mut task).await {
                // The request failed before the kill: the server is gone
                // by itself, or it is alive and gave no answer. Neither is
                // the planned kill.
                Ok(Err(error)) => {
                    return self
                        .failed_before_the_kill(request, kill, during, error)
                        .await;
                }
                // The answer was complete before the kill.
                joined => {
                    self.kill_server(death("answered before the kill"))?;
                    joined.ok()
                }
            }
        } else {
            // Still in flight: kill, then see whether the answer had
            // already left the server.
            self.kill_server(death("in flight"))?;
            match tokio::time::timeout(CUT_REQUEST_WAIT, &mut task).await {
                Ok(joined) => joined.ok(),
                Err(_) => {
                    task.abort();
                    None
                }
            }
        };
        self.killed_with(request, answer)
    }

    /// What a request that ended with the planned kill amounts to, given
    /// the answer that did or did not arrive.
    fn killed_with(
        &mut self,
        request: &Request,
        answer: Option<Result<Reply, SendError>>,
    ) -> Result<Sent, Stop> {
        match answer {
            Some(Ok(reply)) if reply.status == 503 => Ok(Sent::Died { in_doubt: false }),
            Some(Ok(reply)) if reply.status >= 500 => Err(self.fail_availability(format!(
                "{} was answered {}: {}",
                request.label(),
                reply.status,
                reply.text()
            ))),
            Some(Ok(reply)) => Ok(Sent::AnsweredThenDied(reply)),
            Some(Err(_)) | None => Ok(Sent::Died { in_doubt: true }),
        }
    }

    async fn failed_before_the_kill(
        &mut self,
        request: &Request,
        kill: PlannedKill,
        during: &str,
        error: SendError,
    ) -> Result<Sent, Stop> {
        let Some(status) = self.await_death().await else {
            return Err(self.fail_availability(format!(
                "{} got no answer while the server process is alive: {error}",
                request.label()
            )));
        };
        self.accept_own_death(status, Some(kill.step), during)?;
        Ok(Sent::Died { in_doubt: true })
    }

    /// Sends a read. `None` means the server died (a crash point fell).
    pub(super) async fn read(&mut self, request: &Request) -> Result<Option<Reply>, Stop> {
        match self.send_plain(request, None, "a check").await? {
            Sent::Answered(reply) | Sent::AnsweredThenDied(reply) => Ok(Some(reply)),
            Sent::Died { .. } | Sent::Abandoned { .. } => Ok(None),
        }
    }

    pub(super) fn unreadable(&mut self, request: &Request, problem: String) -> Stop {
        self.fail(Violation::general(
            Invariant::Availability,
            format!(
                "{} gave an answer the harness cannot use: {problem}",
                request.label()
            ),
        ))
    }
}
