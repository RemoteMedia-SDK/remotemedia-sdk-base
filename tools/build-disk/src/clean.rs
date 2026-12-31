//! Finding, choosing and removing cargo build output.
//!
//! The unit is a *profile directory*: `target/debug`, `target/release`,
//! `target/<triple>/debug`. One counts only if cargo's own `CACHEDIR.TAG` is in
//! the directory above it (or two above, for a triple) and it holds a cargo lock
//! file next to cargo's internal folders. Nothing else is ever removed, so files
//! people keep beside `target/debug` survive. The layout inside a profile
//! directory changed in cargo 1.100 and is not relied on.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use crate::{shown, size};

const TAG_SIGNATURE: &str = "Signature: 8a477f597d28d172789f06886806bc55";
/// Other tools (pip, uv, pytest, ccache) write a `CACHEDIR.TAG` too.
const TAG_AUTHOR: &str = "created by cargo";
/// Every cargo holds `.cargo-lock` while building; 1.96 added the second and
/// 1.100 the third.
const LOCKS: [&str; 3] = [".cargo-lock", ".cargo-build-lock", ".cargo-artifact-lock"];
const INTERNALS: [&str; 4] = ["deps", "build", ".fingerprint", "incremental"];
const TRASH: &str = ".build-disk-trash-";
/// Never hold cargo build directories worth finding, and can be huge.
const SKIP: [&str; 3] = [".git", "node_modules", "site-packages"];

#[derive(Clone, Debug)]
pub struct Limits {
    /// Remove build output nobody used for this long.
    pub max_age: Duration,
    /// Remove one profile directory that outgrew this. In a checkout used every
    /// day nothing gets old, but each change of settings, features or
    /// dependencies leaves the previous output behind.
    pub max_folder: u64,
    /// Remove the least recently used output until the total is below this.
    pub max_bytes: u64,
    /// The same, until the volume has this much free.
    pub min_free: u64,
    /// Never touch output that changed more recently than this.
    pub idle: Duration,
}

#[derive(Clone, Debug)]
pub struct BuildDir {
    pub path: PathBuf,
    pub bytes: u64,
    pub last_used: SystemTime,
    pub last_written: SystemTime,
    volume: u64,
}

/// What the limits ask to remove. Making one changes nothing on disk.
#[derive(Debug, Default)]
pub struct Plan {
    pub found: Vec<BuildDir>,
    /// To remove, with the reason, least recently used first.
    pub remove: Vec<(BuildDir, String)>,
    /// Over a limit, and why it stays anyway.
    pub keep: Vec<(PathBuf, String)>,
    pub warnings: Vec<String>,
}

/// What became of a [`Plan`].
#[derive(Debug, Default)]
pub struct Outcome {
    pub removed: Vec<BuildDir>,
    pub kept: Vec<(PathBuf, String)>,
}

fn sum<'a>(dirs: impl IntoIterator<Item = &'a BuildDir>) -> u64 {
    dirs.into_iter().map(|d| d.bytes).sum()
}

impl Plan {
    pub fn total(&self) -> u64 {
        sum(&self.found)
    }

    pub fn frees(&self) -> u64 {
        sum(self.remove.iter().map(|(dir, _)| dir))
    }
}

impl Outcome {
    pub fn freed(&self) -> u64 {
        sum(&self.removed)
    }
}

impl std::fmt::Display for Plan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for w in &self.warnings {
            writeln!(f, "warning: {w}")?;
        }
        for (dir, why) in &self.remove {
            writeln!(
                f,
                "remove {:>8}  {}  ({why})",
                size(dir.bytes),
                shown(&dir.path)
            )?;
        }
        for (path, why) in &self.keep {
            writeln!(f, "keep             {}  ({why})", shown(path))?;
        }
        write!(
            f,
            "{} build folders, {}; {} to remove, {}",
            self.found.len(),
            size(self.total()),
            self.remove.len(),
            size(self.frees()),
        )
    }
}

impl std::fmt::Display for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for dir in &self.removed {
            writeln!(f, "removed {:>8}  {}", size(dir.bytes), shown(&dir.path))?;
        }
        for (path, why) in &self.kept {
            writeln!(f, "kept              {}  ({why})", shown(path))?;
        }
        write!(f, "freed {}", size(self.freed()))
    }
}

/// Finds build output below `roots` and picks what `limits` does not allow.
/// Fails if no root is a readable directory.
pub fn plan(roots: &[PathBuf], limits: &Limits) -> io::Result<Plan> {
    plan_at(roots, limits, SystemTime::now(), &|p| {
        fs4::available_space(p)
    })
}

/// [`plan`] with the clock and the free-space reading passed in.
pub fn plan_at(
    roots: &[PathBuf],
    limits: &Limits,
    now: SystemTime,
    free: &dyn Fn(&Path) -> io::Result<u64>,
) -> io::Result<Plan> {
    let mut plan = Plan::default();
    let mut usable = Vec::new();
    for root in roots {
        match fs::canonicalize(root).and_then(|r| fs::read_dir(&r).map(|_| r)) {
            Ok(r) => usable.push(r),
            Err(e) => plan
                .warnings
                .push(format!("cannot read {}: {e}", shown(root))),
        }
    }
    if usable.is_empty() {
        let why = match plan.warnings.is_empty() {
            true => "no folder to look in was given".to_string(),
            false => plan.warnings.join("; "),
        };
        return Err(io::Error::new(io::ErrorKind::NotFound, why));
    }

    // One root may lie within another.
    let mut seen = HashSet::new();
    for profile in usable.iter().flat_map(|root| find(root)) {
        if seen.insert(profile.clone()) {
            plan.found.extend(measure(&profile));
        }
    }
    plan.found.sort_by_key(|d| d.last_used);

    let mut total = plan.total();
    // Bytes the plan has freed so far, per volume.
    let mut freed: HashMap<u64, u64> = HashMap::new();
    for dir in &plan.found {
        let unused = now.duration_since(dir.last_used).unwrap_or_default();
        let why = if is_trash(&dir.path) {
            "left by an interrupted run".to_string()
        } else if unused > limits.max_age {
            format!("unused for {} days", unused.as_secs() / 86_400)
        } else if dir.bytes > limits.max_folder {
            format!("larger than {}", size(limits.max_folder))
        } else if total > limits.max_bytes {
            format!(
                "all build folders together exceed {}",
                size(limits.max_bytes)
            )
        } else {
            let more = freed.get(&dir.volume).copied().unwrap_or(0);
            match free(&dir.path) {
                Ok(f) if f.saturating_add(more) < limits.min_free => {
                    format!("less than {} free on the disk", size(limits.min_free))
                }
                _ => continue,
            }
        };
        match check(dir, limits.idle, now) {
            Ok(_) => {
                total -= dir.bytes;
                *freed.entry(dir.volume).or_default() += dir.bytes;
                plan.remove.push((dir.clone(), why));
            }
            Err(reason) => plan.keep.push((dir.path.clone(), reason)),
        }
    }
    Ok(plan)
}

/// Removes exactly what `plan` lists, except what was used since it was made:
/// a person may have taken an hour to agree to it.
pub fn carry_out(plan: &Plan, limits: &Limits) -> Outcome {
    let mut out = Outcome::default();
    for (planned, _) in &plan.remove {
        let kept = match measure(&planned.path) {
            None => Err("already gone".to_string()),
            Some(now) if now.last_written > planned.last_written => {
                Err("written to since".to_string())
            }
            Some(now) => remove(&now, limits.idle),
        };
        match kept {
            Ok(()) => out.removed.push(planned.clone()),
            Err(why) => out.kept.push((planned.path.clone(), why)),
        }
    }
    out
}

/// The profile directories below `root`, and what an interrupted removal left.
/// Follows no symlink or junction and stays on `root`'s volume.
fn find(root: &Path) -> Vec<PathBuf> {
    let device = fs::metadata(root).map(|m| volume(&m)).ok();
    let mut found = Vec::new();
    let mut todo = vec![root.to_path_buf()];
    while let Some(dir) = todo.pop() {
        if is_cargo_dir(&dir) {
            found.extend(profiles(&dir));
            continue;
        }
        for sub in subdirs(&dir) {
            let name = sub.file_name().unwrap_or_default();
            if SKIP.iter().any(|s| name == *s) {
                continue;
            }
            if cfg!(unix) && fs::symlink_metadata(&sub).map(|m| volume(&m)).ok() != device {
                continue;
            }
            todo.push(sub);
        }
    }
    found
}

/// Whether `dir` carries the tag cargo writes when it creates a build directory.
fn is_cargo_dir(dir: &Path) -> bool {
    let tag = dir.join("CACHEDIR.TAG");
    if !is_file(&tag) {
        return false;
    }
    let mut text = String::new();
    File::open(&tag)
        .and_then(|f| f.take(512).read_to_string(&mut text))
        .is_ok()
        && text.starts_with(TAG_SIGNATURE)
        && text.contains(TAG_AUTHOR)
}

fn profiles(target: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for sub in subdirs(target) {
        if is_profile(&sub) || is_trash(&sub) {
            out.push(sub);
        } else {
            out.extend(
                subdirs(&sub)
                    .into_iter()
                    .filter(|p| is_profile(p) || is_trash(p)),
            );
        }
    }
    out
}

fn is_profile(dir: &Path) -> bool {
    let named = |n: &str| dir.join(n);
    !is_trash(dir)
        && LOCKS.iter().any(|l| is_file(&named(l)))
        && INTERNALS.iter().any(|i| is_dir(&named(i)))
        && !named("Cargo.toml").exists()
        && !named(".git").exists()
}

fn is_trash(dir: &Path) -> bool {
    dir.file_name()
        .is_some_and(|n| n.to_string_lossy().starts_with(TRASH))
}

// `is_symlink` is also true for Windows junctions, so neither helper below ever
// accepts something that leads out of the folder.
fn is_file(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| m.is_file())
}

fn is_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink())
}

/// Real directories in `dir`; unreadable ones have none.
fn subdirs(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir() && !t.is_symlink()))
        .map(|e| e.path())
        .collect()
}

fn measure(profile: &Path) -> Option<BuildDir> {
    let meta = fs::symlink_metadata(profile).ok()?;
    let mut dir = BuildDir {
        path: profile.to_path_buf(),
        bytes: 0,
        last_used: SystemTime::UNIX_EPOCH,
        last_written: SystemTime::UNIX_EPOCH,
        volume: volume(&meta),
    };
    // Cargo hard-links finished binaries, so count each file once.
    let mut linked = HashSet::new();
    let mut todo = vec![profile.to_path_buf()];
    while let Some(at) = todo.pop() {
        for entry in fs::read_dir(&at).into_iter().flatten().flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                todo.push(entry.path());
            }
            if let Some(id) = shared_id(&meta) {
                if !linked.insert(id) {
                    continue;
                }
            }
            dir.bytes += on_disk(&meta);
            if meta.is_file() {
                if let Ok(t) = meta.modified() {
                    dir.last_written = dir.last_written.max(t);
                }
                // A build with nothing to do, or running a binary, writes
                // nothing but does read.
                if let Ok(t) = meta.accessed() {
                    dir.last_used = dir.last_used.max(t);
                }
            }
        }
    }
    dir.last_used = dir.last_used.max(dir.last_written);
    Some(dir)
}

#[cfg(unix)]
fn volume(meta: &fs::Metadata) -> u64 {
    std::os::unix::fs::MetadataExt::dev(meta)
}
/// Windows gives no volume id here; roots are one volume each in practice, and
/// this only refines what a dry run predicts.
#[cfg(not(unix))]
fn volume(_: &fs::Metadata) -> u64 {
    0
}

#[cfg(unix)]
fn on_disk(meta: &fs::Metadata) -> u64 {
    std::os::unix::fs::MetadataExt::blocks(meta) * 512
}
#[cfg(not(unix))]
fn on_disk(meta: &fs::Metadata) -> u64 {
    meta.len()
}

#[cfg(unix)]
fn shared_id(meta: &fs::Metadata) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    (meta.is_file() && meta.nlink() > 1).then(|| meta.ino())
}
#[cfg(not(unix))]
fn shared_id(_: &fs::Metadata) -> Option<u64> {
    None
}

/// Whether `dir` may go now, or why it must stay. Holds cargo's locks on it
/// until the result is dropped.
fn check(dir: &BuildDir, idle: Duration, now: SystemTime) -> Result<Vec<File>, String> {
    let path = &dir.path;
    // Roots were resolved before the search, so a path that resolves to anything
    // but itself was swapped for a link meanwhile.
    if fs::canonicalize(path).ok().as_ref() != Some(path) {
        return Err("changed while looking at it".into());
    }
    if is_trash(path) {
        return Ok(Vec::new());
    }
    if !is_profile(path) {
        return Err("changed while looking at it".into());
    }
    let quiet = now.duration_since(dir.last_written).unwrap_or_default();
    if quiet < idle {
        return Err(format!("written to {} min ago", quiet.as_secs() / 60));
    }
    let locks = lock(path)?;
    match open_in_process(path) {
        Some(user) => Err(format!("in use by {user}")),
        None => Ok(locks),
    }
}

fn remove(dir: &BuildDir, idle: Duration) -> Result<(), String> {
    let path = &dir.path;
    let locks = check(dir, idle, SystemTime::now())?;
    let mut doomed = path.clone();
    if !is_trash(path) {
        // Renaming first makes the removal all-or-nothing for a cargo that
        // starts now: it finds the whole directory or none.
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        doomed.set_file_name(format!("{TRASH}{}-{name}", std::process::id()));
        // Windows refuses to rename a directory while any file in it is open,
        // ours included.
        #[cfg(windows)]
        drop(locks);
        fs::rename(path, &doomed).map_err(|e| format!("in use, or not permitted: {e}"))?;
        #[cfg(not(windows))]
        drop(locks);
    }
    fs::remove_dir_all(&doomed)
        .map_err(|e| format!("only partly removed, a later run finishes it: {e}"))
}

/// Takes the locks cargo holds during a build, without waiting.
fn lock(profile: &Path) -> Result<Vec<File>, String> {
    let mut held = Vec::new();
    for path in LOCKS.iter().map(|l| profile.join(l)).filter(|p| is_file(p)) {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| format!("cannot open {}: {e}", shown(&path)))?;
        match file.try_lock() {
            Ok(()) => held.push(file),
            Err(TryLockError::WouldBlock) => return Err("a build is running".into()),
            Err(TryLockError::Error(e)) => {
                return Err(format!("cannot tell whether a build is running: {e}"))
            }
        }
    }
    Ok(held)
}

/// A process that runs, maps or has open something below `dir`.
#[cfg(target_os = "linux")]
fn open_in_process(dir: &Path) -> Option<String> {
    let me = std::process::id().to_string();
    for process in subdirs(Path::new("/proc")) {
        let pid = process.file_name()?.to_string_lossy().into_owned();
        if pid == me || !pid.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let points_in = |link: PathBuf| fs::read_link(link).is_ok_and(|to| to.starts_with(dir));
        let mapped = || {
            fs::read_to_string(process.join("maps")).is_ok_and(|maps| {
                maps.lines()
                    .filter_map(|l| l.find('/').map(|at| Path::new(&l[at..])))
                    .any(|p| p.starts_with(dir))
            })
        };
        if points_in(process.join("exe"))
            || points_in(process.join("cwd"))
            || fs::read_dir(process.join("fd"))
                .into_iter()
                .flatten()
                .flatten()
                .any(|fd| points_in(fd.path()))
            || mapped()
        {
            let name = fs::read_to_string(process.join("comm")).unwrap_or_default();
            return Some(format!("{} (process {pid})", name.trim()));
        }
    }
    None
}
/// Windows has no list of open files to look through, but it refuses to open a
/// file for one user alone while any program has it open or runs it.
#[cfg(windows)]
fn open_in_process(dir: &Path) -> Option<String> {
    use std::os::windows::fs::OpenOptionsExt;
    const SHARING_VIOLATION: i32 = 32;
    let mut todo = vec![dir.to_path_buf()];
    while let Some(at) = todo.pop() {
        for entry in fs::read_dir(&at).into_iter().flatten().flatten() {
            let path = entry.path();
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                todo.push(path);
            } else if meta.is_file() && !LOCKS.iter().any(|l| entry.file_name() == *l) {
                // Asking to write is what notices a running program. It changes
                // nothing, and a read-only file does not allow it.
                let alone = OpenOptions::new()
                    .read(true)
                    .write(!meta.permissions().readonly())
                    .share_mode(0)
                    .open(&path);
                match alone {
                    Err(e) if e.raw_os_error() == Some(SHARING_VIOLATION) => {
                        return Some(format!("a program that has {} open", shown(&path)));
                    }
                    _ => {}
                }
            }
        }
    }
    None
}
#[cfg(not(any(target_os = "linux", windows)))]
fn open_in_process(_: &Path) -> Option<String> {
    None
}
