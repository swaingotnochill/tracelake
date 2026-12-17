//! The server process of a run: starting it, waiting until it answers, killing
//! it, and telling a planned death from a crash.

use super::*;

impl Exec<'_> {
    pub(super) fn start_server(&mut self, failpoint: Option<String>) -> Result<(), Stop> {
        self.log_offset = log_len(&self.log_path);
        let launch = Launch {
            exe: &self.settings.exe,
            data_dir: &self.data_dir,
            log_path: &self.log_path,
            env: &self.plan.env,
            port: self.port,
            failpoint: failpoint.as_deref(),
        };
        match ServerProcess::start(&launch) {
            Ok(server) => {
                self.event(&format!(
                    "server started: pid {}, port {}, failpoint {failpoint:?}",
                    server.pid(),
                    self.port
                ));
                self.server = Some(server);
                self.client = Client::new(self.port);
                self.armed = failpoint.map(|spec| match spec.split_once(':') {
                    Some((name, _)) => name.to_string(),
                    None => spec,
                });
                Ok(())
            }
            Err(error) => Err(self.fail(Violation::general(
                Invariant::Harness,
                format!("the server process could not be started: {error}"),
            ))),
        }
    }

    /// Waits until the server answers a trace fetch, which needs its hot
    /// store loaded. A server that exits, answers 500, or stays silent past
    /// the deadline did not come back.
    pub(super) async fn wait_ready(&mut self) -> Result<(), Stop> {
        let deadline = Instant::now() + READY_TIMEOUT;
        let mut probe = Request::fetch(&self.plan.namespaces[0], "chaos-ready-probe");
        probe.timeout = PROBE_TIMEOUT;
        let mut port_retries = 0;
        loop {
            if let Some(status) = self.server_exit() {
                let taken = log_since(&self.log_path, self.log_offset).contains(PORT_TAKEN_LOG);
                if taken && port_retries < PORT_RETRIES {
                    port_retries += 1;
                    self.start_on_another_port()?;
                    continue;
                }
                return Err(self.fail_availability(format!(
                    "the server process ended while starting ({status})"
                )));
            }
            self.outcome.stats.requests += 1;
            match self.client.send(&probe).await {
                Ok(reply) if matches!(reply.status, 200 | 404) => {
                    self.event("server is ready");
                    return Ok(());
                }
                Ok(reply) if reply.status >= 500 && reply.status != 503 => {
                    return Err(self.fail_availability(format!(
                        "after the start the server answers {}: {}",
                        reply.status,
                        reply.text()
                    )));
                }
                // 503 while the hot store loads, or not listening yet.
                Ok(_) | Err(_) => {}
            }
            if Instant::now() > deadline {
                return Err(self.fail_availability(format!(
                    "the server did not answer within {} s of its start",
                    READY_TIMEOUT.as_secs()
                )));
            }
            tokio::time::sleep(READY_POLL).await;
        }
    }

    /// Another process took the port between the harness finding it free
    /// and the server binding it: the server starts again on a new one.
    fn start_on_another_port(&mut self) -> Result<(), Stop> {
        self.event("the port was taken; starting again on another one");
        let failpoint = self
            .plan
            .mode
            .failpoint_spec()
            .filter(|_| self.armed.is_some());
        self.port = free_port().map_err(|error| {
            self.fail(Violation::general(Invariant::Harness, error.to_string()))
        })?;
        self.start_server(failpoint)
    }

    /// How the server process ended, if it has.
    pub(super) fn server_exit(&mut self) -> Option<std::process::ExitStatus> {
        self.server
            .as_mut()
            .and_then(|server| server.exited().ok().flatten())
    }

    /// Waits a moment for the server process to be found dead.
    pub(super) async fn await_death(&mut self) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + DEATH_WAIT;
        loop {
            if let Some(status) = self.server_exit() {
                return Some(status);
            }
            if Instant::now() > deadline {
                return None;
            }
            tokio::time::sleep(READY_POLL).await;
        }
    }

    /// `kill -9` by the harness. A server that has already ended by itself
    /// at this point crashed, which is a failure of the run.
    pub(super) fn kill_server(&mut self, death: Death) -> Result<(), Stop> {
        if let Some(status) = self.server_exit() {
            return Err(self.fail_availability(format!(
                "the server process ended by itself ({status}) before the planned kill"
            )));
        }
        if let Some(mut server) = self.server.take() {
            let _ = server.kill();
        }
        if let Ok(mut log) = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.log_path)
        {
            let _ = writeln!(log, "=== chaos harness: kill -9 ({})", death.during);
        }
        self.event(&format!(
            "kill -9 during {} (delay {:?} us, request {})",
            death.during, death.delay_us, death.request
        ));
        self.outcome.deaths.push(death);
        Ok(())
    }

    /// The server ended without a kill by the harness. That is expected
    /// only of an armed crash point, which prints its line and then sends
    /// itself SIGKILL; anything else is a crash.
    pub(super) fn accept_own_death(
        &mut self,
        status: std::process::ExitStatus,
        step: Option<usize>,
        during: &str,
    ) -> Result<(), Stop> {
        let log = log_since(&self.log_path, self.log_offset);
        let by_failpoint = self
            .armed
            .as_ref()
            .filter(|name| ended_by_sigkill(status) && log.contains(&failpoint_line(name)))
            .cloned();
        let Some(name) = by_failpoint else {
            return Err(self.fail_availability(format!(
                "the server process ended by itself ({status}) during {during}"
            )));
        };
        self.server = None;
        self.outcome.failpoint_hit = true;
        self.event(&format!(
            "crash point {name} killed the server during {during}"
        ));
        self.outcome.deaths.push(Death {
            step,
            during: during.to_string(),
            cause: format!("crash point {name}"),
            delay_us: None,
            request: "in flight".to_string(),
        });
        Ok(())
    }
}
