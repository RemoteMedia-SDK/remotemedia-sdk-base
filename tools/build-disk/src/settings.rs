//! What the installer remembers, in `<cargo home>/build-disk/settings.toml`.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use toml_edit::{value, Array, DocumentMut};

use crate::clean::{carry_out, plan, Limits, Outcome, Plan};

#[derive(Clone, Debug, PartialEq)]
pub struct Settings {
    /// Folders to look for build directories in.
    pub roots: Vec<PathBuf>,
    /// Whether a scheduled run asks before it removes something.
    pub ask: bool,
    pub max_gb: u64,
    pub max_folder_gb: u64,
    pub max_age_days: u64,
    pub min_free_gb: u64,
    pub idle_minutes: u64,
}

impl Settings {
    pub fn with_roots(roots: Vec<PathBuf>) -> Self {
        Self {
            roots,
            ask: true,
            max_gb: 40,
            max_folder_gb: 15,
            max_age_days: 14,
            min_free_gb: 20,
            idle_minutes: 60,
        }
    }

    pub fn limits(&self) -> Limits {
        Limits {
            max_age: Duration::from_secs(self.max_age_days.saturating_mul(86_400)),
            max_folder: self.max_folder_gb.saturating_mul(1_000_000_000),
            max_bytes: self.max_gb.saturating_mul(1_000_000_000),
            min_free: self.min_free_gb.saturating_mul(1_000_000_000),
            idle: Duration::from_secs(self.idle_minutes.saturating_mul(60)),
        }
    }

    pub fn load(state: &Path) -> io::Result<Self> {
        let path = file(state);
        let text = fs::read_to_string(&path)
            .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display())))?;
        let bad = |what: &str| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{}: {what}", path.display()),
            )
        };
        let doc: DocumentMut = text.parse().map_err(|e| bad(&format!("{e}")))?;
        let number = |key: &str| {
            doc.get(key)
                .and_then(|v| v.as_integer())
                .and_then(|n| u64::try_from(n).ok())
                .ok_or_else(|| bad(&format!("`{key}` must be a whole number")))
        };
        let roots = doc
            .get("roots")
            .and_then(|v| v.as_array())
            .and_then(|a| a.iter().map(|v| v.as_str().map(PathBuf::from)).collect())
            .ok_or_else(|| bad("`roots` must be a list of folders"))?;
        let ask = doc
            .get("ask")
            .and_then(|v| v.as_bool())
            .ok_or_else(|| bad("`ask` must be true or false"))?;
        Ok(Self {
            roots,
            ask,
            max_gb: number("max_gb")?,
            max_folder_gb: number("max_folder_gb")?,
            max_age_days: number("max_age_days")?,
            min_free_gb: number("min_free_gb")?,
            idle_minutes: number("idle_minutes")?,
        })
    }

    pub fn save(&self, state: &Path) -> io::Result<()> {
        let mut doc = DocumentMut::new();
        let roots: Array = self.roots.iter().map(|r| r.display().to_string()).collect();
        doc["roots"] = value(roots);
        doc["ask"] = value(self.ask);
        for (key, n) in [
            ("max_gb", self.max_gb),
            ("max_folder_gb", self.max_folder_gb),
            ("max_age_days", self.max_age_days),
            ("min_free_gb", self.min_free_gb),
            ("idle_minutes", self.idle_minutes),
        ] {
            doc[key] = value(i64::try_from(n).unwrap_or(i64::MAX));
        }
        fs::create_dir_all(state)?;
        fs::write(
            file(state),
            format!("# Limits of build-disk, read at every run. See `build-disk --help`.\n{doc}"),
        )
    }
}

pub fn file(state: &Path) -> PathBuf {
    state.join("settings.toml")
}

/// Cargo's home directory: `CARGO_HOME`, or `.cargo` in the user's home.
pub fn cargo_home() -> io::Result<PathBuf> {
    std::env::var_os("CARGO_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::home_dir().map(|h| h.join(".cargo")))
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no home directory"))
}

/// How long a scheduled run stays quiet after a "no".
const ASK_AGAIN: Duration = Duration::from_secs(86_400);

/// One scheduled run with the saved settings, logged. Removes nothing unless
/// `ask` agrees or the settings say not to ask. `None` if another run is going
/// on or the last answer was a recent "no".
pub fn scheduled_run(
    state: &Path,
    ask: &dyn Fn(&Plan) -> Option<bool>,
) -> io::Result<Option<Outcome>> {
    let settings = Settings::load(state)?;
    // Windows locks a file only through a handle that may read or write all of
    // it; one opened to append is refused.
    let running = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(state.join("running.lock"))?;
    match running.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(None),
        Err(TryLockError::Error(e)) => {
            log(state, &format!("failed: cannot lock running.lock: {e}"))?;
            return Err(e);
        }
    }
    let refused = state.join("refused");
    if settings.ask {
        let since = fs::metadata(&refused).and_then(|m| m.modified()).ok();
        let recent = |t: SystemTime| t.elapsed().is_ok_and(|e| e < ASK_AGAIN);
        if since.is_some_and(recent) {
            return Ok(None);
        }
    }
    let limits = settings.limits();
    let plan = plan(&settings.roots, &limits)
        .inspect_err(|e| drop(log(state, &format!("failed: {e}"))))?;
    log(state, &plan.to_string())?;
    if plan.remove.is_empty() {
        return Ok(Some(Outcome::default()));
    }
    match if settings.ask { ask(&plan) } else { Some(true) } {
        Some(true) => {
            let outcome = carry_out(&plan, &limits);
            log(state, &outcome.to_string())?;
            Ok(Some(outcome))
        }
        Some(false) => {
            fs::write(&refused, "")?;
            log(state, "not agreed to; nothing removed")?;
            Ok(Some(Outcome::default()))
        }
        None => {
            log(
                state,
                "nothing removed: run `build-disk clean` to agree to it, or \
                 `build-disk install --unattended` to agree in advance",
            )?;
            Ok(Some(Outcome::default()))
        }
    }
}

/// Appends to `clean.log`, starting it over when it passes 1 MB.
fn log(state: &Path, text: &str) -> io::Result<()> {
    let path = state.join("clean.log");
    if fs::metadata(&path).is_ok_and(|m| m.len() > 1_000_000) {
        fs::rename(&path, state.join("clean.old.log"))?;
    }
    let mut file: File = OpenOptions::new().create(true).append(true).open(path)?;
    writeln!(file, "{} UTC\n{text}\n", utc(SystemTime::now()))
}

/// `2026-12-31 03:48`, from the days-to-date algorithm for the proleptic
/// Gregorian calendar with the year starting in March.
fn utc(time: SystemTime) -> String {
    let secs = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let days = secs / 86_400 + 719_468;
    let era = days / 146_097;
    let day_of_era = days % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}",
        secs / 3_600 % 24,
        secs / 60 % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates() {
        for (secs, text) in [
            (0, "1970-01-01 00:00"),
            (951_782_400, "2000-02-29 00:00"),
            (1_798_688_940, "2026-12-31 03:49"),
        ] {
            assert_eq!(utc(UNIX_EPOCH + Duration::from_secs(secs)), text);
        }
    }

    #[test]
    fn settings_survive_a_round_trip_and_bad_ones_are_refused() {
        let state = tempfile::tempdir().unwrap();
        let mut s = Settings::with_roots(vec!["/a b".into(), r"D:\x".into()]);
        s.max_gb = 7;
        s.save(state.path()).unwrap();
        assert_eq!(Settings::load(state.path()).unwrap(), s);

        for bad in ["roots = 3", "roots = []\nmax_gb = -1", "max_gb ="] {
            fs::write(file(state.path()), bad).unwrap();
            assert!(Settings::load(state.path()).is_err(), "{bad}");
        }
    }
}
