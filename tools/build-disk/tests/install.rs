//! The changes an installation makes, and that undoing it restores the machine.

use std::fs;
use std::path::Path;

use build_disk::clean::{plan, Plan};
use build_disk::install::{add_profile, remove_profile, Machine};
use build_disk::settings::{scheduled_run, Settings};

fn machine(home: &Path) -> Machine {
    Machine {
        cargo_home: home.to_path_buf(),
        program: home.join("bin/build-disk-scheduled"),
        schedule: false,
    }
}

const MINE: &str = "\
# my settings
[net]
git-fetch-with-cli = true  # proxy

[profile.dev.package.\"*\"]
debug = false # third-party
";

#[test]
fn keeps_comments_and_existing_values() {
    let change = add_profile(Path::new("c"), MINE).unwrap();
    assert_eq!(change.added, ["profile.dev.debug = \"line-tables-only\""]);
    assert_eq!(change.left.len(), 1);
    assert!(change.text.starts_with(MINE), "{}", change.text);

    let theirs = "[profile.dev]\ndebug = 2\n";
    let change = add_profile(Path::new("c"), theirs).unwrap();
    assert!(change.text.contains("debug = 2"), "{}", change.text);
}

#[test]
fn install_then_uninstall_restores_the_configuration() {
    for before in ["", MINE, "[profile]\ndev = { opt-level = 1 }\n"] {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.toml");
        if !before.is_empty() {
            fs::write(&config, before).unwrap();
        }
        let machine = machine(dir.path());
        let settings = Settings::with_roots(vec![dir.path().into()]);
        machine.install(&settings).unwrap();
        // Installing again must not lose track of what the first run added.
        machine.install(&settings).unwrap();
        let during = fs::read_to_string(&config).unwrap();
        assert!(during.contains("line-tables-only"), "{during}");

        machine.uninstall().unwrap();
        assert_eq!(fs::read_to_string(&config).unwrap_or_default(), before);
        assert!(!dir.path().join("build-disk").exists());
        machine.uninstall().unwrap();
    }
}

#[test]
fn uninstall_keeps_a_value_changed_since() {
    let change = add_profile(Path::new("c"), "").unwrap();
    let edited = change.text.replace("\"line-tables-only\"", "2");
    let after = remove_profile(Path::new("c"), &edited, &change.added).unwrap();
    assert_eq!(after.trim(), "[profile.dev]\ndebug = 2");
}

#[test]
fn a_broken_configuration_is_reported_and_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("config.toml");
    fs::write(&config, "[profile\n").unwrap();
    let machine = machine(dir.path());
    let settings = Settings::with_roots(vec![dir.path().into()]);
    assert!(machine.describe_install(&settings).is_err());
    assert!(machine.install(&settings).is_err());
    assert_eq!(fs::read_to_string(&config).unwrap(), "[profile\n");
    assert!(!dir.path().join("build-disk").exists());
}

/// A machine whose limits pick one build folder, and that folder.
fn overfull(ask: bool) -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("build-disk");
    let target = dir.path().join("project/target");
    fs::create_dir_all(target.join("debug/deps")).unwrap();
    fs::write(target.join("debug/deps/x"), "x").unwrap();
    fs::write(target.join("debug/.cargo-lock"), "").unwrap();
    let tag = "Signature: 8a477f597d28d172789f06886806bc55\n# created by cargo.\n";
    fs::write(target.join("CACHEDIR.TAG"), tag).unwrap();
    let mut settings = Settings::with_roots(vec![dir.path().into()]);
    settings.ask = ask;
    settings.max_folder_gb = 0;
    settings.idle_minutes = 0;
    settings.save(&state).unwrap();
    (dir, state, target.join("debug"))
}

/// What the runs so far logged, and what a new plan would say and why.
fn explain(state: &std::path::Path) -> String {
    let log = fs::read_to_string(state.join("clean.log")).unwrap_or_default();
    let settings = Settings::load(state).unwrap();
    let now = plan(&settings.roots, &settings.limits());
    format!("log:\n{log}\nplan now: {now:#?}")
}

#[test]
fn a_scheduled_run_removes_only_after_a_yes() {
    let (_guard, state, debug) = overfull(true);
    let asked = std::cell::Cell::new(0);
    let answer = |a: Option<bool>| {
        let asked = &asked;
        move |plan: &Plan| {
            assert_eq!(plan.remove.len(), 1, "{plan:#?}");
            asked.set(asked.get() + 1);
            a
        }
    };
    // Nobody can be asked, then a no, which is not asked again the same day.
    scheduled_run(&state, &answer(None)).unwrap();
    scheduled_run(&state, &answer(Some(false))).unwrap();
    assert!(scheduled_run(&state, &answer(Some(true)))
        .unwrap()
        .is_none());
    assert!(debug.exists(), "{}", explain(&state));
    assert_eq!(asked.get(), 2, "{}", explain(&state));

    fs::remove_file(state.join("refused")).unwrap();
    scheduled_run(&state, &answer(Some(true))).unwrap();
    assert!(!debug.exists(), "{}", explain(&state));
    let log = fs::read_to_string(state.join("clean.log")).unwrap();
    assert!(
        log.contains("not agreed to") && log.contains("freed"),
        "{log}"
    );
}

#[test]
fn an_unattended_run_does_not_ask() {
    let (_guard, state, debug) = overfull(false);
    scheduled_run(&state, &|_| panic!("asked")).unwrap();
    assert!(!debug.exists(), "{}", explain(&state));
}

#[test]
fn a_second_run_at_the_same_time_does_nothing() {
    let (_guard, state, debug) = overfull(false);
    let running = fs::File::create(state.join("running.lock")).unwrap();
    running.lock().unwrap();
    assert!(scheduled_run(&state, &|_| None).unwrap().is_none());
    assert!(debug.exists());
}
