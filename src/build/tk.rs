//! triskaidekaphile as the scheduler behind the local daemon, for `tri`.
//!
//! The daemon stays the store: iets registers the closure there as usual and
//! reads the outputs back from it. Only the build of a ready set changes
//! hands. Instead of one `BuildPathsWithResults`, the set's derivations go to
//! `triskaidekaphile stream` as its feed (docs: triskaidekaphile
//! docs/research/evaluator-protocol.md), which places the builds across the
//! pool and copies every output home, to this daemon. Whatever it did, the
//! verdict of each job is then read off the daemon: every wanted output valid
//! is a success. A scheduler that claims more than it brought home cannot
//! make a build look done.
//!
//! triskaidekaphile runs as a separate program, never linked in: iets is
//! LGPL-2.1-or-later and triskaidekaphile has no licence chosen yet.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufWriter, Seek, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use std::{env, str};

use super::backend::{Backend, Batch, Drv, Job, Phase, Status, Worker};
use crate::error::{Error, Result};
use crate::jobs::line::{json_str, json_str_list};
use crate::remote::event::Event;
use crate::remote::plan::{Object, Plan};
use crate::remote::worker::{Missing, Options, Transport};
use crate::store::narinfo::Fetched;
use crate::store::path::StorePath;

/// Why a run happened, as triskaidekaphile labels its metrics
/// (`TRISKAIDEKAPHILE_PURPOSE`): the `tri` subcommand, so a dashboard can
/// tell a `tri develop` from a `tri build`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Purpose {
    Build,
    Develop,
    PrintDevEnv,
    Run,
    Shell,
    FlakeCheck,
}

impl Purpose {
    pub fn label(self) -> &'static str {
        match self {
            Purpose::Build => "tri-build",
            Purpose::Develop => "tri-develop",
            Purpose::PrintDevEnv => "tri-print-dev-env",
            Purpose::Run => "tri-run",
            Purpose::Shell => "tri-shell",
            Purpose::FlakeCheck => "tri-flake-check",
        }
    }
}

/// How this process reaches triskaidekaphile.
#[derive(Debug, Clone)]
pub struct Tk {
    pub purpose: Purpose,
    /// Its per-job lines, which `-v`/`-L` ask for; otherwise `--quiet`.
    pub verbose: bool,
    program: OsString,
}

impl Tk {
    /// `TRI_TRISKAIDEKAPHILE` names the program, else `triskaidekaphile`
    /// on `PATH`.
    pub fn new(purpose: Purpose, verbose: bool) -> Tk {
        Tk {
            purpose,
            verbose,
            program: env::var_os("TRI_TRISKAIDEKAPHILE")
                .filter(|p| !p.is_empty())
                .unwrap_or_else(|| "triskaidekaphile".into()),
        }
    }
}

static ACTIVE: OnceLock<Tk> = OnceLock::new();

/// From now on, every build on the local daemon goes through `tk`.
/// Once per process: a second call keeps the first.
pub fn activate(tk: Tk) {
    let _ = ACTIVE.set(tk);
}

/// The scheduler local builds go through, when `tri` set one.
pub fn active() -> Option<&'static Tk> {
    ACTIVE.get()
}

/// The feed for one ready set: the derivations of its closure with their
/// ATerms, so triskaidekaphile reads none of them back, then each job as a
/// root, then the end.
fn feed(jobs: &[Job], drvs: &[Drv], to: &mut dyn Write) -> io::Result<()> {
    for d in drvs {
        to.write_all(b"{\"drv\":")?;
        to.write_all(&json_str(&d.path.to_string()))?;
        if let Ok(text) = str::from_utf8(&d.aterm) {
            to.write_all(b",\"aterm\":")?;
            to.write_all(&json_str(text))?;
        }
        to.write_all(b"}\n")?;
    }
    for j in jobs {
        to.write_all(b"{\"want\":")?;
        to.write_all(&json_str(&j.drv.to_string()))?;
        // an empty list means every output, which the feed says by leaving
        // the list out
        if !j.outputs.is_empty() {
            to.write_all(b",\"outputs\":")?;
            to.write_all(&json_str_list(j.outputs.iter()))?;
        }
        to.write_all(b"}\n")?;
    }
    to.write_all(b"{\"eof\":true}\n")
}

/// The feed as a file triskaidekaphile reads to the end, not a pipe: if it
/// exits early, a write to a pipe would raise SIGPIPE, which iets leaves at
/// its default, and end this process before `tri` could hand over to nix.
fn feed_file(jobs: &[Job], drvs: &[Drv]) -> Result<File> {
    let mut f =
        tempfile::tempfile().map_err(|e| Error::io("creating the triskaidekaphile feed", e))?;
    {
        let mut w = BufWriter::new(&mut f);
        feed(jobs, drvs, &mut w)
            .and_then(|()| w.flush())
            .map_err(|e| Error::io("writing the triskaidekaphile feed", e))?;
    }
    f.rewind()
        .map_err(|e| Error::io("rewinding the triskaidekaphile feed", e))?;
    Ok(f)
}

/// Builds `batch` through triskaidekaphile, then asks `worker`'s daemon,
/// which is triskaidekaphile's home, what came of each job.
pub fn submit(
    tk: &Tk,
    worker: &mut Worker,
    batch: &Batch<'_>,
    on_event: &mut dyn FnMut(Event),
) -> Result<HashMap<String, Status>> {
    // the closure is in the daemon already; without it, triskaidekaphile
    // reads the .drv files back from the store
    let drvs = (batch.drvs)(true).unwrap_or_default();
    let file = feed_file(batch.jobs, &drvs).map_err(Error::local)?;
    let mut cmd = Command::new(&tk.program);
    // a caller that names the purpose itself keeps it: `just deploy` runs
    // `tri build` as `deploy`, which its dashboards select on
    if env::var_os("TRISKAIDEKAPHILE_PURPOSE").is_none_or(|p| p.is_empty()) {
        cmd.env("TRISKAIDEKAPHILE_PURPOSE", tk.purpose.label());
    }
    cmd.arg("stream")
        .stdin(Stdio::from(file))
        // the root output paths it prints are read off the daemon instead
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if !tk.verbose {
        cmd.arg("--quiet");
    }
    let status = cmd.status().map_err(|e| {
        Error::io(
            format!("running {}", PathBuf::from(&tk.program).display()),
            e,
        )
        .local()
    })?;
    let mut out = HashMap::new();
    for j in batch.jobs {
        let missing = missing_outputs(worker, j, on_event)?;
        let verdict = if missing.is_empty() {
            Status::ok()
        } else {
            Status::failed(
                format!(
                    "triskaidekaphile ({status}) did not bring {} of '{}' home",
                    missing.into_iter().collect::<Vec<_>>().join(", "),
                    j.drv
                ),
                1,
            )
        };
        out.insert(j.drv.to_string(), verdict);
    }
    Ok(out)
}

/// The wanted outputs of `job` the daemon does not hold, by name.
fn missing_outputs(
    worker: &mut Worker,
    job: &Job,
    on_event: &mut dyn FnMut(Event),
) -> Result<BTreeSet<String>> {
    let map = worker.outputs(&job.drv.to_string(), on_event)?;
    let wanted: Vec<(String, Option<String>)> = map
        .into_iter()
        .filter(|(n, _)| job.outputs.is_empty() || job.outputs.contains(n))
        .collect();
    let mut missing: BTreeSet<String> = job
        .outputs
        .iter()
        .filter(|n| !wanted.iter().any(|(w, _)| w == *n))
        .cloned()
        .collect();
    let known: Vec<(String, StorePath)> = wanted
        .into_iter()
        .filter_map(|(n, p)| match p.and_then(|p| StorePath::parse(&p).ok()) {
            Some(p) => Some((n, p)),
            None => {
                missing.insert(n);
                None
            }
        })
        .collect();
    let refs: Vec<&StorePath> = known.iter().map(|(_, p)| p).collect();
    let valid = worker.query_valid(&refs, on_event)?;
    missing.extend(
        known
            .into_iter()
            .filter(|(_, p)| !valid.contains(p.base_name()))
            .map(|(n, _)| n),
    );
    Ok(missing)
}

/// The local daemon with triskaidekaphile building its ready sets.
pub struct TkBackend {
    tk: &'static Tk,
    worker: Worker,
    build: Duration,
}

impl TkBackend {
    pub fn open(
        tk: &'static Tk,
        transport: &Transport,
        options: &Options,
        on_event: &mut dyn FnMut(Event),
    ) -> Result<TkBackend> {
        Ok(TkBackend {
            tk,
            worker: Worker::open(transport, options, on_event)?,
            build: Duration::ZERO,
        })
    }
}

impl Backend for TkBackend {
    fn query_valid(
        &mut self,
        paths: &[&StorePath],
        on_event: &mut dyn FnMut(Event),
    ) -> Result<HashSet<String>> {
        self.worker.query_valid(paths, on_event)
    }

    fn substitute(&mut self, paths: &[StorePath], on_event: &mut dyn FnMut(Event)) -> Result<()> {
        self.worker.substitute(paths, on_event)
    }

    fn add_objects(&mut self, objects: &[&Object], on_event: &mut dyn FnMut(Event)) -> Result<u64> {
        self.worker.add_objects(objects, on_event)
    }

    fn add_fetched(
        &mut self,
        missing: &[Arc<Fetched>],
        on_event: &mut dyn FnMut(Event),
    ) -> Result<u64> {
        self.worker.add_fetched(missing, on_event)
    }

    fn submit(
        &mut self,
        batch: &Batch<'_>,
        on_event: &mut dyn FnMut(Event),
    ) -> Result<HashMap<String, Status>> {
        let t0 = Instant::now();
        let r = submit(self.tk, &mut self.worker, batch, on_event);
        self.build += t0.elapsed();
        r
    }

    fn missing(&mut self, jobs: &[Job], on_event: &mut dyn FnMut(Event)) -> Result<Missing> {
        self.worker.missing(jobs, on_event)
    }

    fn outputs(
        &mut self,
        drv: &str,
        on_event: &mut dyn FnMut(Event),
    ) -> Result<BTreeMap<String, Option<String>>> {
        self.worker.outputs(drv, on_event)
    }

    fn fetch(&mut self, store_path: &str, dir: &Path) -> Result<()> {
        self.worker.fetch(store_path, dir)
    }

    fn references(&mut self, store_path: &str) -> Result<BTreeSet<StorePath>> {
        self.worker.references(store_path)
    }

    fn add_root(&mut self, store_path: &str, link: &Path) -> Result<()> {
        self.worker.add_root(store_path, link)
    }

    fn out_links(&mut self, links: &[(String, Option<PathBuf>)]) -> Result<()> {
        self.worker.out_links(links)
    }

    fn note_connect(&mut self, d: Duration) {
        self.worker.note_connect(d);
    }

    fn note_upload(&mut self, p: Phase) {
        self.worker.note_upload(p);
    }

    fn report(&self, plan: &Plan, plan_time: Duration) -> String {
        format!(
            "{}\ntriskaidekaphile: {:.3}s",
            self.worker.report(plan, plan_time),
            self.build.as_secs_f64()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::drv;
    use super::*;

    #[test]
    fn the_feed_names_the_closure_then_the_roots_then_the_end() {
        let jobs = [
            Job {
                drv: drv("app"),
                outputs: vec![],
            },
            Job {
                drv: drv("lib"),
                outputs: vec!["dev".into()],
            },
        ];
        let drvs = [Drv {
            path: drv("lib"),
            aterm: Arc::new(b"Derive([])".to_vec()),
        }];
        let mut out = Vec::new();
        feed(&jobs, &drvs, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(
            lines[0],
            format!("{{\"drv\":\"{}\",\"aterm\":\"Derive([])\"}}", drv("lib"))
        );
        assert_eq!(lines[1], format!("{{\"want\":\"{}\"}}", drv("app")));
        assert_eq!(
            lines[2],
            format!("{{\"want\":\"{}\",\"outputs\":[\"dev\"]}}", drv("lib"))
        );
        assert_eq!(lines[3], "{\"eof\":true}");
    }

    #[test]
    fn purposes_fit_the_label_triskaidekaphile_keeps() {
        for p in [
            Purpose::Build,
            Purpose::Develop,
            Purpose::PrintDevEnv,
            Purpose::Run,
            Purpose::Shell,
            Purpose::FlakeCheck,
        ] {
            // telemetry.rs: a purpose longer than 32 bytes becomes `adhoc`
            assert!(p.label().len() <= 32 && p.label().starts_with("tri-"));
        }
    }
}
