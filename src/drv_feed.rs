//! The derivation feed to a build scheduler: each derivation goes out as soon as
//! the evaluation makes it, not after the evaluation.
//!
//! `IETS_DRV_FEED=PATH` turns it on for `nix-instantiate` and for
//! `eval-jobs` run as one process (`--max-memory-size 0`). A thread beside
//! the evaluation registers each new derivation's closure with the daemon
//! (`build::upload::StreamUpload`, as `eval-jobs` instantiates), then writes
//! one line per derivation to PATH, with the derivation itself, so the
//! reader need not read the `.drv` back. Each root follows as it is known
//! (the attributes of `eval-jobs` as they finish, the roots of
//! `nix-instantiate` at the end), and then the end:
//!
//! ```text
//! {"drv":"/nix/store/…-hello-2.12.drv","aterm":"Derive([…])"}   in the store, with its closure
//! {"want":"/nix/store/…-hello-2.12.drv","outputs":["out"]}
//! {"eof":true}
//! ```
//!
//! A scheduler that reads them (triskaidekaphile `stream`) plans while the
//! evaluation goes on and starts on each root as soon as it is named.

use std::collections::HashSet;
use std::io::Write;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{Builder, JoinHandle};

use crate::build::backend::Worker;
use crate::build::upload::{StreamUpload, Uploader};
use crate::builtins::derivation::DrvInfo;
use crate::error::{Error, Result};
use crate::eval::Known;
use crate::jobs::line::{json_str, json_str_list};
use crate::parallel::shared::SharedMap;
use crate::remote::worker::{Options, Transport};
use crate::session;
use crate::store::path::StorePath;

/// The most derivations registered in one daemon round trip.
const BATCH: usize = 256;

enum Item {
    Made(StorePath),
    /// A root and the outputs wanted of it.
    Want(StorePath, Vec<String>),
    End,
}

/// The evaluation's end of the feed: `derivationStrict` tells it about
/// each derivation it makes (`made`), and a command about each root as it
/// is known (`want`).
#[derive(Clone)]
pub struct Hook(Sender<Item>);

impl Hook {
    pub fn made(&self, drv: StorePath) {
        // the thread is gone only after an upload failed, which `finish`
        // reports
        let _ = self.0.send(Item::Made(drv));
    }

    /// A root, announced after every derivation made before it.
    pub fn want(&self, drv: StorePath, outputs: Vec<String>) {
        let _ = self.0.send(Item::Want(drv, outputs));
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
        let mut up = StreamUpload::new(drvs.clone(), sources);
        let (tx, rx) = channel::<Item>();
        let thread = Builder::new()
            .name("drv-feed".into())
            .stack_size(64 << 20)
            .spawn(session::bind(move || {
                // two fibers can make the same derivation, and an import
                // renders one again: each is announced once
                let mut announced: HashSet<StorePath> = HashSet::new();
                let mut write = |text: &[u8]| {
                    out.write_all(text)
                        .and_then(|()| out.flush())
                        .map_err(|e| Error::io("writing the derivation feed", e))
                };
                loop {
                    let items = next_items(&rx);
                    let mut made = Vec::new();
                    for item in items {
                        match item {
                            Item::Made(d) => {
                                if announced.insert(d.clone()) {
                                    made.push(d);
                                }
                            }
                            Item::Want(d, outputs) => {
                                announce(&mut made, &mut up, &mut worker, &drvs, &mut write)?;
                                let mut line = b"{\"want\":".to_vec();
                                line.extend(json_str(&d.to_string()));
                                line.extend(b",\"outputs\":");
                                line.extend(json_str_list(outputs.iter()));
                                line.extend(b"}\n");
                                write(&line)?;
                            }
                            Item::End => {
                                announce(&mut made, &mut up, &mut worker, &drvs, &mut write)?;
                                drop(write);
                                return Ok(out);
                            }
                        }
                    }
                    announce(&mut made, &mut up, &mut worker, &drvs, &mut write)?;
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

    /// Names the roots after every derivation made so far, then ends the
    /// stream once they are all written.
    pub fn finish(self, roots: &[(StorePath, String)]) -> Result<()> {
        for (drv, output) in roots {
            let _ = self.tx.send(Item::Want(drv.clone(), vec![output.clone()]));
        }
        let _ = self.tx.send(Item::End);
        let mut out = self
            .thread
            .join()
            .map_err(|_| Error::Protocol("derivation feed thread panicked".into()))??;
        out.write_all(b"{\"eof\":true}\n")
            .and_then(|()| out.flush())
            .map_err(|e| Error::io("writing the derivation feed", e))
    }
}

/// Registers `made` with the daemon, then writes a line for each, with its
/// ATerm when this evaluation kept it as text; empties `made`.
fn announce(
    made: &mut Vec<StorePath>,
    up: &mut StreamUpload,
    worker: &mut Worker,
    drvs: &SharedMap<StorePath, DrvInfo>,
    write: &mut impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    if made.is_empty() {
        return Ok(());
    }
    // the daemon holds each `.drv` before the scheduler hears of it, so it
    // can read it from the store when the text is not in the line
    up.upload(worker, made, &mut |_| {})?;
    let mut lines = Vec::new();
    for d in made.drain(..) {
        lines.extend(b"{\"drv\":");
        lines.extend(json_str(&d.to_string()));
        let text = drvs.get(&d).and_then(|i| i.aterm);
        if let Some(text) = text.as_deref().and_then(|t| std::str::from_utf8(t).ok()) {
            lines.extend(b",\"aterm\":");
            lines.extend(json_str(text));
        }
        lines.extend(b"}\n");
    }
    write(&lines)
}

/// The first item, waited for, and what queued behind it, up to `BATCH`
/// derivations; `End`, or every sender gone, ends the list.
fn next_items(rx: &Receiver<Item>) -> Vec<Item> {
    let mut items = match rx.recv() {
        Ok(i) => vec![i],
        Err(_) => return vec![Item::End],
    };
    let mut made = usize::from(matches!(items[0], Item::Made(_)));
    while made < BATCH && !matches!(items.last(), Some(Item::End)) {
        match rx.try_recv() {
            Ok(i) => {
                made += usize::from(matches!(i, Item::Made(_)));
                items.push(i);
            }
            Err(_) => break,
        }
    }
    items
}
