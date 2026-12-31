use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use build_disk::clean::{carry_out, plan, Plan};
use build_disk::desktop::default_roots;
use build_disk::install::Machine;
use build_disk::settings::{cargo_home, Settings};

const HELP: &str = "\
Keeps cargo build directories (target/debug, target/release, ...) from filling the disk.

build-disk install    set this machine up: cargo settings, limits, schedule
build-disk uninstall  undo that
build-disk clean      show what is over the limits, ask, then remove it
  --dry-run           show what would happen and change nothing
  --yes               answer this command's question with yes

What a running build or program uses is never removed.

Settings, for install and clean:
  --root <folder>     look for build directories here; repeatable
                      (default: home; on Windows also every other fixed drive)
  --max-gb <n>        keep all build output together under this (40)
  --max-folder-gb <n> empty any one target/debug, target/release, ... over this (15)
  --max-age-days <n>  remove output unused for this long (14)
  --min-free-gb <n>   keep this much of the disk free (20)
  --idle-minutes <n>  never touch output written to this recently (60)
  --no-schedule       install without a schedule
  --unattended        let the schedule remove without asking each time
  --ask               take that back

Settings are saved in <cargo home>/build-disk/settings.toml; clean.log is beside it.
";

#[derive(Default)]
struct Args {
    command: String,
    dry_run: bool,
    yes: bool,
    no_schedule: bool,
    /// Whether scheduled runs ask, if the command line says.
    ask: Option<bool>,
    roots: Vec<PathBuf>,
    numbers: Vec<(String, u64)>,
}

fn parse(mut args: impl Iterator<Item = String>) -> Result<Args, String> {
    let mut out = Args::default();
    while let Some(arg) = args.next() {
        let mut next = || args.next().ok_or(format!("{arg} needs a value"));
        match arg.as_str() {
            "--dry-run" => out.dry_run = true,
            "--yes" => out.yes = true,
            "--no-schedule" => out.no_schedule = true,
            "--unattended" => out.ask = Some(false),
            "--ask" => out.ask = Some(true),
            "-h" | "--help" | "help" => out.command = "help".into(),
            "--root" => out.roots.push(next()?.into()),
            "--max-gb" | "--max-folder-gb" | "--max-age-days" | "--min-free-gb"
            | "--idle-minutes" => {
                let text = next()?;
                let n = text
                    .parse()
                    .map_err(|_| format!("{arg}: `{text}` is not a whole number"))?;
                out.numbers.push((arg, n));
            }
            _ if arg.starts_with('-') || !out.command.is_empty() => {
                return Err(format!("unknown argument `{arg}`"))
            }
            _ => out.command = arg,
        }
    }
    Ok(out)
}

impl Args {
    /// `base` with what the command line says instead. Folders must exist.
    fn apply(&self, base: Settings) -> Result<Settings, String> {
        let mut s = base;
        if !self.roots.is_empty() {
            s.roots = self.roots.clone();
        }
        if s.roots.is_empty() {
            s.roots = default_roots();
        }
        if s.roots.is_empty() {
            return Err("no home directory; use --root".into());
        }
        for root in &mut s.roots {
            let full = std::fs::canonicalize(&root)
                .map_err(|e| format!("cannot use {}: {e}", root.display()))?;
            if !full.is_dir() {
                return Err(format!("{} is not a folder", root.display()));
            }
            *root = full;
        }
        for (name, n) in &self.numbers {
            match name.as_str() {
                "--max-gb" => s.max_gb = *n,
                "--max-folder-gb" => s.max_folder_gb = *n,
                "--max-age-days" => s.max_age_days = *n,
                "--min-free-gb" => s.min_free_gb = *n,
                _ => s.idle_minutes = *n,
            }
        }
        s.ask = self.ask.unwrap_or(s.ask);
        Ok(s)
    }
}

fn agreed(question: &str) -> io::Result<bool> {
    print!("{question} [y/N] ");
    io::stdout().flush()?;
    let mut answer = String::new();
    io::stdin().read_line(&mut answer)?;
    Ok(matches!(
        answer.trim().to_lowercase().as_str(),
        "y" | "yes" | "j" | "ja"
    ))
}

fn preview(settings: &Settings) -> Result<Plan, String> {
    plan(&settings.roots, &settings.limits()).map_err(|e| e.to_string())
}

fn go(args: Args) -> Result<(), String> {
    let text = |e: io::Error| e.to_string();
    let home = cargo_home().map_err(text)?;
    let state = home.join("build-disk");
    let machine = |schedule| -> Result<Machine, String> {
        let me = std::env::current_exe().map_err(|e| e.to_string())?;
        let name = format!("build-disk-scheduled{}", std::env::consts::EXE_SUFFIX);
        Ok(Machine {
            cargo_home: home.clone(),
            program: me.with_file_name(name),
            schedule,
        })
    };
    // A second install or a one-off clean starts from what is installed.
    let saved = || match state.join("settings.toml").exists() {
        true => Settings::load(&state).map_err(|e| e.to_string()),
        false => Ok(Settings::with_roots(Vec::new())),
    };
    match args.command.as_str() {
        "help" | "" => print!("{HELP}"),
        "clean" => {
            let settings = args.apply(saved()?)?;
            let plan = preview(&settings)?;
            println!("{plan}");
            if args.dry_run || plan.remove.is_empty() {
                return Ok(());
            }
            if args.yes || agreed("\nRemove these?").map_err(text)? {
                println!("{}", carry_out(&plan, &settings.limits()));
            } else {
                println!("Nothing was removed.");
            }
        }
        "install" => {
            let settings = args.apply(saved()?)?;
            let machine = machine(!args.no_schedule)?;
            if machine.schedule && !machine.program.is_file() {
                return Err(format!("{} is missing", machine.program.display()));
            }
            // A build directory is what this tool deletes.
            let in_build_dir = |p: &std::path::Path| p.join("CACHEDIR.TAG").exists();
            if machine.schedule && machine.program.ancestors().any(in_build_dir) {
                return Err(
                    "run `cargo install --path tools/build-disk` first, then \
                            `build-disk install`: the schedule must not point into a build folder"
                        .into(),
                );
            }
            println!("{}", machine.describe_install(&settings).map_err(text)?);
            println!("As of now, these limits pick:");
            println!("{}", preview(&settings)?);
            if args.dry_run {
                println!("\nDry run: nothing was changed.");
            } else if args.yes || agreed("\nMake these changes?").map_err(text)? {
                machine.install(&settings).map_err(text)?;
                println!("Installed. `build-disk uninstall` undoes it.");
            } else {
                println!("Nothing was changed.");
            }
        }
        "uninstall" => {
            let machine = machine(!args.no_schedule)?;
            println!("{}", machine.describe_uninstall().map_err(text)?);
            if args.dry_run {
                println!("Dry run: nothing was changed.");
            } else if args.yes || agreed("Undo these?").map_err(text)? {
                machine.uninstall().map_err(text)?;
                println!("Undone. `cargo uninstall build-disk` removes the program itself.");
            } else {
                println!("Nothing was changed.");
            }
        }
        unknown => {
            return Err(format!(
                "unknown command `{unknown}`; see `build-disk help`"
            ))
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    match parse(std::env::args().skip(1)).and_then(go) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("build-disk: {e}");
            ExitCode::FAILURE
        }
    }
}
