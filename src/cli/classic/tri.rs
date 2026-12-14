//! `tri`: `nix` with iets evaluating and triskaidekaphile building.
//!
//! The same binary as iets, called `tri`. It must never be less reliable
//! than the nix it stands in for, so it does only what it is sure of and
//! hands everything else to the real nix, with the arguments the user typed:
//!
//! - `build`, `develop` and `print-dev-env` are iets' classic `nix` with
//!   triskaidekaphile as the scheduler of the local daemon (`build::tk`). If
//!   that path ends in anything but success, one line says so and the real
//!   nix runs the same command. A build that really fails so runs twice;
//!   the first attempt is the cheap one to lose.
//! - `run` and `shell` build their installables that way, then let the real
//!   nix run, which finds them built. `flake check` does the same with every
//!   `checks.<system>` attribute, unless `--no-build` leaves nothing to build.
//! - Every other subcommand is the real nix's from the start, as is
//!   everything with `TRI_SHIM=off`.
//!
//! iets reads local flakes only. A remote one (`github:`, `git+ssh:`, a
//! registry name) is locked and fetched by the real nix (`nix flake
//! metadata`), and iets gets the store path it fetched, with its `narHash`,
//! `rev`, `revCount` and `lastModified`, so the flake's `self` is what Nix
//! would make of the remote reference (`flake::locked_store_flake`).

use std::collections::BTreeMap;
use std::env;
use std::process::{Command, Stdio};

use super::{ORIGINAL_ARGV, fallback, local, nix};
use crate::build::tk::{self, Purpose, Tk};
use crate::cli::cwd;
use crate::nixbin;
use crate::remote::worker::Connection;
use crate::session::exit;
use crate::store::hash::{Hash, HashAlgo};
use crate::sys::process;
use crate::{api, argv, error, log};

const REAL: &str = "nix";

/// What `tri` does with one subcommand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sub {
    /// iets' classic `nix` runs it, with tk behind the daemon.
    Own(Purpose),
    /// iets and tk build what it needs; then the real nix runs it.
    Prebuild(Purpose),
    /// `flake check`: the checks are built first, unless `--no-build`.
    FlakeCheck { build: bool },
    /// The real nix, untouched.
    Nix,
}

/// Runs `tri ARGS`. `argv` is everything after `argv[0]`.
pub fn main(argv: &[String]) -> i32 {
    let _ = ORIGINAL_ARGV.set(argv.to_vec());
    if env::var("TRI_SHIM").is_ok_and(|v| v == "off") {
        real_nix(argv);
    }
    let Ok(k) = nix::find_sub(argv) else {
        real_nix(argv)
    };
    let sub = classify(argv, k);
    let verbose = argv
        .iter()
        .any(|a| matches!(a.as_str(), "-v" | "--verbose" | "-L" | "--print-build-logs"));
    match sub {
        Sub::Nix => real_nix(argv),
        Sub::Own(purpose) => {
            tk::activate(Tk::new(purpose, verbose));
            let ours = locked_installables(argv, k);
            let code = nix::main(&ours);
            if code != 0 {
                fallback(REAL, argv, &format!("iets/triskaidekaphile exited {code}"));
            }
            code
        }
        Sub::Prebuild(purpose) => {
            tk::activate(Tk::new(purpose, verbose));
            prebuild(&globals(argv, k, purpose), &installables(argv, k, purpose));
            real_nix(argv)
        }
        Sub::FlakeCheck { build: false } => real_nix(argv),
        Sub::FlakeCheck { build: true } => {
            tk::activate(Tk::new(Purpose::FlakeCheck, verbose));
            let flakes = installables(argv, k, Purpose::FlakeCheck);
            let flake = locked(flakes.first().map_or(".", String::as_str));
            let globals = globals(argv, k, Purpose::FlakeCheck);
            match nix::check_names(&globals, &flake) {
                Ok(checks) if checks.is_empty() => {}
                Ok(checks) => prebuild(&globals, &checks),
                Err(why) => log::line(&format!("tri: not pre-building the checks: {why}")),
            }
            real_nix(argv)
        }
    }
}

fn classify(argv: &[String], k: usize) -> Sub {
    match argv[k].as_str() {
        "build" => Sub::Own(Purpose::Build),
        "develop" => Sub::Own(Purpose::Develop),
        "print-dev-env" => Sub::Own(Purpose::PrintDevEnv),
        "run" => Sub::Prebuild(Purpose::Run),
        "shell" => Sub::Prebuild(Purpose::Shell),
        "flake" if argv.get(k + 1).is_some_and(|s| s == "check") => Sub::FlakeCheck {
            build: !argv[k + 2..]
                .iter()
                .take_while(|a| *a != "--")
                .any(|a| a == "--no-build"),
        },
        _ => Sub::Nix,
    }
}

/// A subcommand's command line as `tri` needs it: where its installables
/// are, and the global flags given anywhere, which a pre-build needs too
/// (`--impure`, `--option`).
#[derive(Debug, Default)]
struct Scan {
    installables: Vec<usize>,
    globals: Vec<String>,
}

/// `argv[k]`'s positional arguments, up to where the rest belongs to the
/// program it runs. `None` for a command line this does not understand,
/// which then gets no pre-build.
fn scan(argv: &[String], k: usize, purpose: Purpose) -> Option<Scan> {
    let start = if purpose == Purpose::FlakeCheck {
        k + 2
    } else {
        k + 1
    };
    let mut s = Scan {
        globals: argv[..k].to_vec(),
        ..Scan::default()
    };
    let mut i = start;
    while i < argv.len() {
        let a = argv[i].as_str();
        match (purpose, a) {
            (_, "--") => break,
            (Purpose::Develop | Purpose::Shell, "-c" | "--command") => break,
            (Purpose::Build, "-o" | "--out-link") => i += 1,
            (
                Purpose::Develop,
                "-k" | "--keep" | "--keep-env-var" | "-u" | "--unset" | "--unset-env-var",
            ) => i += 1,
            // an attribute path into an expression, not a flake
            (_, "--expr" | "-f" | "--file") => return None,
            (_, a) if a.starts_with('-') => {
                // a flag of the subcommand's own takes no value where iets
                // knows it; elsewhere iets falls back on it
                if let Some(n) = nix::global_arity(a) {
                    s.globals.extend(argv.iter().skip(i).take(n + 1).cloned());
                    i += n;
                }
            }
            _ => {
                s.installables.push(i);
                // `nix run INSTALLABLE ARGS…`: what follows is the program's
                if purpose == Purpose::Run {
                    break;
                }
            }
        }
        i += 1;
    }
    Some(s)
}

fn installables(argv: &[String], k: usize, purpose: Purpose) -> Vec<String> {
    match scan(argv, k, purpose) {
        Some(s) if s.installables.is_empty() => vec![".".into()],
        Some(s) => s
            .installables
            .into_iter()
            .map(|i| argv[i].clone())
            .collect(),
        None => Vec::new(),
    }
}

fn globals(argv: &[String], k: usize, purpose: Purpose) -> Vec<String> {
    scan(argv, k, purpose)
        .map(|s| s.globals)
        .unwrap_or_default()
}

/// `argv` with each remote flake installable locked to its store path.
fn locked_installables(argv: &[String], k: usize) -> Vec<String> {
    let purpose = match argv[k].as_str() {
        "develop" => Purpose::Develop,
        "print-dev-env" => Purpose::PrintDevEnv,
        _ => Purpose::Build,
    };
    let mut out = argv.to_vec();
    for i in scan(argv, k, purpose)
        .map(|s| s.installables)
        .unwrap_or_default()
    {
        out[i] = locked(&argv[i]);
    }
    out
}

/// Builds `installables` with iets and triskaidekaphile, leaving the outputs
/// on the local daemon for the real nix to find. A failure only says so:
/// the real nix runs next either way.
fn prebuild(globals: &[String], installables: &[String]) {
    if installables.is_empty() {
        return;
    }
    let mut build: Vec<String> = globals.to_vec();
    build.extend(["build".into(), "--no-link".into()]);
    build.extend(installables.iter().map(|i| locked(i)));
    let code = nix::main(&build);
    if code != 0 {
        log::line(&format!(
            "tri: iets/triskaidekaphile could not build ahead (exit {code}); nix builds what is missing"
        ));
    }
}

/// `installable` with its flake reference locked by the real nix when iets
/// cannot read it as it is, else `installable` itself. Any trouble leaves it
/// as it is: iets then falls back to the real nix on it.
fn locked(installable: &str) -> String {
    let (loc, fragment) = match installable.split_once('#') {
        Some((l, f)) => (l, Some(f)),
        None => (installable, None),
    };
    // a store path is no flake; iets falls back on it
    if api::flake_ref(loc, &cwd()).is_ok() || loc.starts_with('/') {
        return installable.to_string();
    }
    match lock(loc) {
        Ok(url) => match fragment {
            Some(f) => format!("{url}#{f}"),
            None => url,
        },
        Err(why) => {
            log::line(&format!("tri: cannot lock '{loc}' for iets: {why}"));
            installable.to_string()
        }
    }
}

/// `nix flake metadata --json REF`, as the locked `path:` reference to the
/// tree it fetched.
fn lock(loc: &str) -> Result<String, String> {
    let real = nixbin::real(REAL).ok_or("no real nix on PATH")?;
    let out = Command::new(&real)
        .args(["flake", "metadata", "--json"])
        .arg(argv::os(loc))
        .stdin(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .map_err(|e| format!("running {}: {e}", real.display()))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        let last = err
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("");
        return Err(format!("nix flake metadata: {last}"));
    }
    let meta: serde_json::Value =
        serde_json::from_slice(&out.stdout).map_err(|e| format!("nix flake metadata: {e}"))?;
    locked_url(&meta, &|path| nar_hash(path))
}

/// The locked reference `meta` (`nix flake metadata --json`) describes.
/// `nar_hash` answers for a tree whose lock leaves the `narHash` out, as
/// Determinate Nix's does.
fn locked_url(
    meta: &serde_json::Value,
    nar_hash: &dyn Fn(&str) -> Result<String, String>,
) -> Result<String, String> {
    let path = meta["path"].as_str().ok_or("no store path")?;
    let locked = meta["locked"].as_object().ok_or("no locked input")?;
    if locked.contains_key("dir") || meta["original"].get("dir").is_some() {
        return Err("a flake in a subdirectory ('dir')".into());
    }
    let mut q: BTreeMap<&str, String> = BTreeMap::new();
    let hash = match locked.get("narHash").and_then(|h| h.as_str()) {
        Some(h) => h.to_string(),
        None => nar_hash(path)?,
    };
    q.insert("narHash", hash);
    if let Some(r) = locked.get("rev").and_then(|r| r.as_str()) {
        q.insert("rev", r.to_string());
    }
    for key in ["revCount", "lastModified"] {
        let v = locked.get(key).or_else(|| meta.get(key));
        if let Some(n) = v.and_then(serde_json::Value::as_u64) {
            q.insert(key, n.to_string());
        }
    }
    let query: Vec<String> = q
        .into_iter()
        .map(|(k, v)| format!("{k}={}", percent(&v)))
        .collect();
    Ok(format!("path:{path}?{}", query.join("&")))
}

/// The `narHash` of `path` as the local daemon has it, in SRI form.
fn nar_hash(path: &str) -> Result<String, String> {
    let e = |e: error::Error| e.to_string();
    let mut conn = Connection::open(&local(), &mut |_| {}).map_err(e)?;
    let info = conn
        .query_path_info(path, &mut |_| {})
        .map_err(e)?
        .ok_or_else(|| format!("the daemon has no '{path}'"))?;
    let h = info
        .nar_hash
        .strip_prefix("sha256:")
        .unwrap_or(&info.nar_hash);
    Hash::parse_any(h, Some(HashAlgo::Sha256))
        .map(|h| h.to_sri())
        .map_err(|e| e.to_string())
}

/// A query value as a URL holds it: `+`, `/` and `=` of a base64 hash
/// would otherwise read as a space and as separators.
fn percent(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The real nix with what the user typed.
fn real_nix(argv: &[String]) -> ! {
    let Some(real) = nixbin::real(REAL) else {
        eprintln!("tri: no real nix on PATH");
        exit(1)
    };
    let mut cmd = Command::new(&real);
    cmd.args(argv.iter().map(|a| argv::os(a)));
    let e = process::exec(&mut cmd, REAL);
    eprintln!("tri: cannot exec '{}': {e}", real.display());
    exit(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn subcommands() {
        let sub = |a: &[&str]| {
            let a = args(a);
            classify(&a, nix::find_sub(&a).unwrap())
        };
        assert_eq!(sub(&["build", "."]), Sub::Own(Purpose::Build));
        assert_eq!(sub(&["--impure", "develop"]), Sub::Own(Purpose::Develop));
        assert_eq!(sub(&["run", "nixpkgs#hello"]), Sub::Prebuild(Purpose::Run));
        assert_eq!(sub(&["shell", "a", "b"]), Sub::Prebuild(Purpose::Shell));
        assert_eq!(sub(&["flake", "check"]), Sub::FlakeCheck { build: true });
        assert_eq!(
            sub(&["flake", "check", "--no-build"]),
            Sub::FlakeCheck { build: false }
        );
        assert_eq!(sub(&["flake", "metadata"]), Sub::Nix);
        assert_eq!(sub(&["repl"]), Sub::Nix);
        assert_eq!(sub(&["eval", "--expr", "1"]), Sub::Nix);
    }

    #[test]
    fn installables_stop_where_the_program_starts() {
        let at = |a: &[&str], p| {
            let a = args(a);
            let k = nix::find_sub(&a).unwrap();
            installables(&a, k, p)
        };
        assert_eq!(
            at(&["run", "nixpkgs#cowsay", "moo", "--", "-x"], Purpose::Run),
            ["nixpkgs#cowsay"]
        );
        assert_eq!(at(&["run"], Purpose::Run), ["."]);
        assert_eq!(
            at(&["shell", "a", "--impure", "b", "-c", "c"], Purpose::Shell),
            ["a", "b"]
        );
        assert_eq!(
            at(&["develop", "--command", "cargo", "x#y"], Purpose::Develop),
            ["."]
        );
        assert_eq!(
            at(
                &["build", "-o", "out", "--option", "a", "b", ".#x"],
                Purpose::Build
            ),
            [".#x"]
        );
        assert_eq!(
            at(&["flake", "check", "github:a/b"], Purpose::FlakeCheck),
            ["github:a/b"]
        );
        assert!(at(&["build", "--expr", "1"], Purpose::Build).is_empty());
    }

    #[test]
    fn a_lock_from_determinate_nix_gets_the_daemons_nar_hash() {
        let meta = serde_json::json!({
            "path": "/nix/store/agx186f1zsr1bwdq57bf1mcz1x4nr7x7-source",
            "lastModified": 1796840808u64,
            "locked": {"lastModified": 1796840808u64, "owner": "NixOS", "repo": "nixpkgs",
                       "rev": "a349d4b3ce421fa2a68b233bf13609665ebf0884", "type": "github"},
            "original": {"owner": "NixOS", "repo": "nixpkgs", "type": "github"},
        });
        let url = locked_url(&meta, &|_| Ok("sha256-Ci+/=".into())).unwrap();
        assert_eq!(
            url,
            "path:/nix/store/agx186f1zsr1bwdq57bf1mcz1x4nr7x7-source?lastModified=1796840808&narHash=sha256-Ci%2B%2F%3D&rev=a349d4b3ce421fa2a68b233bf13609665ebf0884"
        );
        let mut sub = meta.clone();
        sub["original"]["dir"] = "x".into();
        assert!(locked_url(&sub, &|_| Ok("h".into())).is_err());
    }
}
