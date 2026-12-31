//! Setting a machine up, and undoing it.
//!
//! Three changes, all for the current user: debug-info settings in cargo's own
//! configuration, the cleaner's settings, and a schedule that runs the cleaner.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

use toml_edit::{value, DocumentMut, Item, Table};

use crate::settings::Settings;

/// How often the cleaner runs.
pub const EVERY_HOURS: u32 = 3;
const NAME: &str = "build-disk";
/// The settings that matter for size. A key someone already set is left alone.
const PROFILE: [(&[&str], &str); 2] = [
    (&["profile", "dev", "debug"], "\"line-tables-only\""),
    (&["profile", "dev", "package", "*", "debug"], "false"),
];

fn other(text: impl Into<String>) -> io::Error {
    io::Error::other(text.into())
}

/// The cargo configuration of the user. Cargo prefers a file named `config`
/// over `config.toml` when both exist.
pub fn cargo_config(cargo_home: &Path) -> PathBuf {
    let old = cargo_home.join("config");
    match old.is_file() {
        true => old,
        false => cargo_home.join("config.toml"),
    }
}

fn read_or_empty(path: &Path) -> io::Result<String> {
    match fs::read_to_string(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(String::new()),
        other => other.map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display()))),
    }
}

fn parse(path: &Path, text: &str) -> io::Result<DocumentMut> {
    text.parse()
        .map_err(|e| other(format!("{} is not valid TOML: {e}", path.display())))
}

/// What installing does to a cargo configuration.
#[derive(Debug)]
pub struct ConfigChange {
    pub text: String,
    pub added: Vec<String>,
    /// Keys that already had a value, which stays.
    pub left: Vec<String>,
}

pub fn add_profile(path: &Path, text: &str) -> io::Result<ConfigChange> {
    let mut doc = parse(path, text)?;
    let (mut added, mut left) = (Vec::new(), Vec::new());
    for (keys, setting) in PROFILE {
        let (last, tables) = keys.split_last().expect("not empty");
        let mut at: &mut Item = doc.as_item_mut();
        for key in tables {
            let table = at
                .as_table_like_mut()
                .ok_or_else(|| other(format!("{}: `{key}` is not in a table", path.display())))?;
            at = table.entry(key).or_insert_with(|| {
                let mut t = Table::new();
                t.set_implicit(true);
                Item::Table(t)
            });
        }
        // A table that gets its header now goes to the end of the file, not
        // above the user's own comments.
        if let Some(table) = at.as_table_mut().filter(|t| t.is_implicit()) {
            table.set_position(isize::MAX);
        }
        let table = at
            .as_table_like_mut()
            .ok_or_else(|| other(format!("{}: {keys:?} is not a table", path.display())))?;
        match table.get(last) {
            Some(now) => left.push(format!("{} = {}", dotted(keys), now.to_string().trim())),
            None => {
                let setting: toml_edit::Value = setting.parse().expect("valid TOML");
                table.insert(last, value(setting.clone()));
                added.push(format!("{} = {setting}", dotted(keys)));
            }
        }
    }
    Ok(ConfigChange {
        text: doc.to_string(),
        added,
        left,
    })
}

/// Takes out the settings listed in `added`, unless they were changed since.
pub fn remove_profile(path: &Path, text: &str, added: &[String]) -> io::Result<String> {
    let mut doc = parse(path, text)?;
    for (keys, setting) in PROFILE {
        if !added.contains(&format!("{} = {setting}", dotted(keys))) {
            continue;
        }
        let ours = |item: &Item| item.to_string().trim() == setting;
        take(doc.as_item_mut(), keys, &ours);
    }
    Ok(doc.to_string())
}

/// Removes the key at `keys` if `ours` agrees, and every table that leaves empty.
fn take(item: &mut Item, keys: &[&str], ours: &dyn Fn(&Item) -> bool) {
    let Some(table) = item.as_table_like_mut() else {
        return;
    };
    let (key, rest) = keys.split_first().expect("not empty");
    let Some(inner) = table.get_mut(key) else {
        return;
    };
    let gone = match rest.is_empty() {
        true => ours(inner),
        false => {
            take(inner, rest, ours);
            inner.as_table_like().is_some_and(|t| t.is_empty())
        }
    };
    if gone {
        table.remove(key);
        // Without its last own key, the table needs no `[header]` either.
        if table.iter().all(|(_, inner)| inner.is_table()) {
            if let Some(table) = item.as_table_mut() {
                table.set_implicit(true);
            }
        }
    }
}

fn dotted(keys: &[&str]) -> String {
    let quoted: Vec<_> = keys
        .iter()
        .map(|k| if *k == "*" { "\"*\"" } else { k })
        .collect();
    quoted.join(".")
}

/// Everything one installation touches.
pub struct Machine {
    pub cargo_home: PathBuf,
    /// The program the schedule starts.
    pub program: PathBuf,
    /// Register the schedule with the operating system.
    pub schedule: bool,
}

impl Machine {
    pub fn state(&self) -> PathBuf {
        self.cargo_home.join(NAME)
    }

    fn added_file(&self) -> PathBuf {
        self.state().join("added-to-cargo-config.txt")
    }

    /// The changes in words, with no effect.
    pub fn describe_install(&self, settings: &Settings) -> io::Result<String> {
        let config = cargo_config(&self.cargo_home);
        let change = add_profile(&config, &read_or_empty(&config)?)?;
        let mut out = format!("1. Cargo settings, {}\n", config.display());
        for line in &change.added {
            out += &format!("   add   {line}\n");
        }
        for line in &change.left {
            out += &format!("   keep  {line}  (already set)\n");
        }
        out += &format!(
            "2. Cleaner settings and log, {}\n   \
             look in {}\n   \
             pick build output unused for {} days and any one folder over {} GB,\n   \
             then the least recently used until all of it is under {} GB and the\n   \
             disk has {} GB free; never what was written to in the last {} minutes\n   \
             or is in use\n   \
             {}\n",
            self.state().display(),
            settings
                .roots
                .iter()
                .map(|r| crate::shown(r))
                .collect::<Vec<_>>()
                .join(", "),
            settings.max_age_days,
            settings.max_folder_gb,
            settings.max_gb,
            settings.min_free_gb,
            settings.idle_minutes,
            match (settings.ask, cfg!(windows)) {
                (false, _) => "remove it without asking each time",
                (true, true) => "show it in a window and ask before removing it",
                (true, false) => "only write it to the log; `build-disk clean` shows it and asks",
            },
        );
        if self.schedule {
            out += &format!(
                "3. Schedule, every {EVERY_HOURS} hours: {}\n   run {}\n",
                schedule::DESCRIPTION,
                self.program.display()
            );
        }
        Ok(out)
    }

    pub fn install(&self, settings: &Settings) -> io::Result<()> {
        if self.schedule {
            schedule::available()?;
        }
        let config = cargo_config(&self.cargo_home);
        let before = read_or_empty(&config)?;
        let change = add_profile(&config, &before)?;
        settings.save(&self.state())?;
        if !change.added.is_empty() {
            // A second install must not forget what the first one added.
            let mut added = read_or_empty(&self.added_file())?;
            for line in &change.added {
                if !added.lines().any(|l| l == line) {
                    added += &format!("{line}\n");
                }
            }
            if !before.is_empty() {
                fs::write(self.state().join("cargo-config.before.toml"), &before)?;
            }
            fs::write(self.added_file(), added)?;
            write_whole(&config, &change.text)?;
        }
        if self.schedule {
            schedule::add(&self.program)?;
        }
        Ok(())
    }

    pub fn describe_uninstall(&self) -> io::Result<String> {
        let config = cargo_config(&self.cargo_home);
        let mut out = String::from("1. Remove the schedule\n");
        let added = read_or_empty(&self.added_file())?;
        out += &format!("2. Take back from {}\n", config.display());
        for line in added.lines() {
            out += &format!("   {line}  (unless changed since)\n");
        }
        out += &format!("3. Delete {}\n", self.state().display());
        Ok(out)
    }

    pub fn uninstall(&self) -> io::Result<()> {
        if self.schedule {
            schedule::remove()?;
        }
        let added: Vec<String> = read_or_empty(&self.added_file())?
            .lines()
            .map(str::to_string)
            .collect();
        let config = cargo_config(&self.cargo_home);
        let now = read_or_empty(&config)?;
        let after = remove_profile(&config, &now, &added)?;
        if after.trim().is_empty() && !now.trim().is_empty() {
            fs::remove_file(&config)?;
        } else if after != now {
            write_whole(&config, &after)?;
        }
        match fs::remove_dir_all(self.state()) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }
}

/// Replaces `path` in one step, so cargo never reads half a configuration.
/// Follows a symlink, as dotfile managers use.
fn write_whole(path: &Path, text: &str) -> io::Result<()> {
    let path = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let new = path.with_extension("build-disk-new");
    fs::write(&new, text)?;
    if let Ok(meta) = fs::metadata(&path) {
        fs::set_permissions(&new, meta.permissions())?;
    }
    fs::rename(&new, &path)
}

fn run(program: &str, args: &[&str]) -> io::Result<()> {
    let out = Command::new(program)
        .args(args)
        .output()
        .map_err(|e| io::Error::new(e.kind(), format!("{program}: {e}")))?;
    if out.status.success() {
        return Ok(());
    }
    let text = [&out.stdout[..], &out.stderr[..]].concat();
    Err(other(format!(
        "{program} {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&text).trim()
    )))
}

#[cfg(windows)]
mod schedule {
    use super::*;

    pub const DESCRIPTION: &str = "Task Scheduler task \"build-disk\"";

    pub fn available() -> io::Result<()> {
        Ok(())
    }

    pub fn add(program: &Path) -> io::Result<()> {
        let quoted = format!("\"{}\"", program.display());
        let every = EVERY_HOURS.to_string();
        run(
            "schtasks",
            &[
                "/Create", "/F", "/TN", NAME, "/SC", "HOURLY", "/MO", &every, "/TR", &quoted,
            ],
        )
    }

    pub fn remove() -> io::Result<()> {
        // Querying fails when the task does not exist.
        match run("schtasks", &["/Query", "/TN", NAME]) {
            Ok(()) => run("schtasks", &["/Delete", "/F", "/TN", NAME]),
            Err(_) => Ok(()),
        }
    }
}

#[cfg(target_os = "linux")]
mod schedule {
    use super::*;

    pub const DESCRIPTION: &str = "systemd user timer \"build-disk\"";

    fn units() -> io::Result<PathBuf> {
        std::env::var_os("XDG_CONFIG_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(|| std::env::home_dir().map(|h| h.join(".config")))
            .map(|c| c.join("systemd/user"))
            .ok_or_else(|| other("no home directory"))
    }

    pub fn available() -> io::Result<()> {
        run("systemctl", &["--user", "show-environment"]).map_err(|e| {
            other(format!(
                "systemd does not run here, so nothing could start the cleaner ({e}).\n\
                 In WSL, put these two lines in /etc/wsl.conf, run `wsl --shutdown` in\n\
                 Windows, and install again:\n[boot]\nsystemd=true"
            ))
        })
    }

    pub fn add(program: &Path) -> io::Result<()> {
        let dir = units()?;
        fs::create_dir_all(&dir)?;
        // Quoting and `%` are systemd's; the rest of a path is literal.
        let program = program
            .display()
            .to_string()
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('%', "%%")
            .replace('$', "$$");
        fs::write(
            dir.join("build-disk.service"),
            format!(
                "[Unit]\nDescription=Remove unused cargo build output\n\n\
                 [Service]\nType=oneshot\nExecStart=\"{program}\"\nNice=19\nIOSchedulingClass=idle\n"
            ),
        )?;
        fs::write(
            dir.join("build-disk.timer"),
            format!(
                "[Unit]\nDescription=Remove unused cargo build output\n\n\
                 [Timer]\nOnStartupSec=10min\nOnUnitActiveSec={EVERY_HOURS}h\n\n\
                 [Install]\nWantedBy=timers.target\n"
            ),
        )?;
        run("systemctl", &["--user", "daemon-reload"])?;
        run(
            "systemctl",
            &["--user", "enable", "--now", "build-disk.timer"],
        )
    }

    pub fn remove() -> io::Result<()> {
        let dir = units()?;
        if !dir.join("build-disk.timer").exists() {
            return Ok(());
        }
        run(
            "systemctl",
            &["--user", "disable", "--now", "build-disk.timer"],
        )?;
        for unit in ["build-disk.timer", "build-disk.service"] {
            fs::remove_file(dir.join(unit))?;
        }
        run("systemctl", &["--user", "daemon-reload"])
    }
}

#[cfg(not(any(windows, target_os = "linux")))]
mod schedule {
    use super::*;

    pub const DESCRIPTION: &str = "not supported on this system";

    pub fn available() -> io::Result<()> {
        Err(other(
            "no schedule on this system; use --no-schedule and run `build-disk clean` yourself",
        ))
    }

    pub fn add(_: &Path) -> io::Result<()> {
        available()
    }

    pub fn remove() -> io::Result<()> {
        Ok(())
    }
}
