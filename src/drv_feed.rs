//! The derivation feed to a build scheduler: each derivation goes out as soon as
//! the evaluation makes it, not after the evaluation.
//!
//! `IETS_DRV_FEED=PATH` turns it on for `nix-instantiate`. A thread beside
//! the evaluation registers each new derivation's closure with the daemon
//! (`build::upload::StreamUpload`, as `eval-jobs` instantiates), then writes
//! one line per derivation to PATH. At the end come the roots and the end:
//!
//! ```text
//! {"drv":"/nix/store/…-hello-2.12.drv"}        in the store, with its closure
//! {"want":"/nix/store/…-hello-2.12.drv","outputs":["out"]}
//! {"eof":true}
//! ```
//!
//! A scheduler that reads them (triskaidekaphile `stream`) starts building
//! what is sure to be needed while the evaluation goes on. The protocol is
//! in its docs/research/evaluator-protocol.md.

use std::collections::HashSet;
use std::io::Write;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{Builder, JoinHandle};

use crate::build::backend::Worker;
use crate::build::upload::{StreamUpload, Uploader};
use crate::builtins::derivation::DrvInfo;
use crate::error::{Error, Result};
use crate::eval::Known;
use crate::parallel::shared::SharedMap;
use crate::remote::worker::{Options, Transport};
use crate::session;
use crate::store::path::StorePath;

/// The most derivations registered in one daemon round trip.
const BATCH: usize = 256;

enum Item {
    Made(StorePath),
    End,
}

/// The evaluation's end of the feed: `derivationStrict` tells it about
/// each derivation it makes (`made`).
pub struct Hook(Sender<Item>);

impl Hook {
    pub fn made(&self, drv: StorePath) {
        // the thread is gone only after an upload failed, which `finish`
        // reports
        let _ = self.0.send(Item::Made(drv));
    }
}

/// The thread that registers and announces derivations.
pub struct Feed {
    tx: Sender<Item>,
    thread: JoinHandle<Result<Box<dyn Write + Send>>>,
}

impl Feed {
    pub fn start(
        transport: &Transport,
        drvs: SharedMap<StorePath, DrvInfo>,
        sources: SharedMap<StorePath, Known>,
        mut out: Box<dyn Write + Send>,
    ) -> Result<(Feed, Hook)> {
        let mut worker = Worker::open(transport, &Options::default(), &mut |_| {})?;
        let mut up = StreamUpload::new(drvs, sources);
        let (tx, rx) = channel::<Item>();
        let thread = Builder::new()
            .name("drv-feed".into())
            .stack_size(64 << 20)
            .spawn(session::bind(move || {
                // two fibers can make the same derivation, and an import
                // renders one again: each is announced once
                let mut announced: HashSet<StorePath> = HashSet::new();
                loop {
                    let (mut batch, end) = next_batch(&rx);
                    batch.retain(|d| announced.insert(d.clone()));
                    if !batch.is_empty() {
                        // the daemon holds each `.drv` before the scheduler
                        // hears of it, so it can read it from the store
                        up.upload(&mut worker, &batch, &mut |_| {})?;
                        let mut lines = String::new();
                        for d in &batch {
                            lines.push_str(&format!("{{\"drv\":\"{d}\"}}\n"));
                        }
                        out.write_all(lines.as_bytes())
                            .and_then(|()| out.flush())
                            .map_err(|e| Error::io("writing the derivation feed", e))?;
                    }
                    if end {
                        return Ok(out);
                    }
                }
            }))
            .map_err(|e| Error::io("starting the derivation feed thread", e))?;
        Ok((
            Feed {
                tx: tx.clone(),
                thread,
            },
            Hook(tx),
        ))
    }

    /// Waits for every derivation made so far to be announced, then names
    /// the roots and ends the stream.
    pub fn finish(self, roots: &[(StorePath, String)]) -> Result<()> {
        let _ = self.tx.send(Item::End);
        let mut out = self
            .thread
            .join()
            .map_err(|_| Error::Protocol("derivation feed thread panicked".into()))??;
        let mut lines = String::new();
        for (drv, output) in roots {
            lines.push_str(&format!(
                "{{\"want\":\"{drv}\",\"outputs\":[\"{output}\"]}}\n"
            ));
        }
        lines.push_str("{\"eof\":true}\n");
        out.write_all(lines.as_bytes())
            .and_then(|()| out.flush())
            .map_err(|e| Error::io("writing the derivation feed", e))
    }
}

/// The first derivation, waited for, and what queued behind it. The second
/// is true once `End` came or every sender is gone.
fn next_batch(rx: &Receiver<Item>) -> (Vec<StorePath>, bool) {
    let mut batch = Vec::new();
    match rx.recv() {
        Ok(Item::Made(d)) => batch.push(d),
        Ok(Item::End) | Err(_) => return (batch, true),
    }
    while batch.len() < BATCH {
        match rx.try_recv() {
            Ok(Item::Made(d)) => batch.push(d),
            Ok(Item::End) => return (batch, true),
            Err(_) => break,
        }
    }
    (batch, false)
}
