//! Cleaning real files: what goes, and above all what stays.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use build_disk::clean::{carry_out, plan, plan_at, Limits, Outcome, Plan};

const DAY: Duration = Duration::from_secs(86_400);
const TAG: &str = "Signature: 8a477f597d28d172789f06886806bc55\n\
                   # This file is a cache directory tag created by cargo.\n";

fn limits() -> Limits {
    Limits {
        max_age: 14 * DAY,
        max_folder: u64::MAX,
        max_bytes: u64::MAX,
        min_free: 0,
        idle: Duration::from_secs(3_600),
    }
}

fn write(path: &Path, bytes: usize) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, vec![7; bytes]).unwrap();
}

/// A project with sources and build output of `kb` kB that is `days` old.
fn project(at: &Path, profile: &str, kb: usize, days: u32) -> PathBuf {
    write(&at.join("src/main.rs"), 100);
    write(&at.join("Cargo.toml"), 100);
    let target = at.join("target");
    let dir = target.join(profile);
    write(&dir.join("deps/lib.rlib"), kb * 1000);
    write(&dir.join(".cargo-lock"), 0);
    fs::write(target.join("CACHEDIR.TAG"), TAG).unwrap();
    age(&dir, days);
    dir
}

fn age(dir: &Path, days: u32) {
    let then = SystemTime::now() - days * DAY;
    let times = fs::FileTimes::new().set_modified(then).set_accessed(then);
    for file in ["deps/lib.rlib", ".cargo-lock"] {
        let f = File::options().write(true).open(dir.join(file)).unwrap();
        f.set_times(times).unwrap();
    }
}

fn planned(root: &Path, limits: &Limits) -> Plan {
    plan(&[root.to_path_buf()], limits).unwrap()
}

/// Plans and removes. What the plan keeps counts as kept.
fn run(root: &Path, limits: &Limits) -> Outcome {
    let plan = planned(root, limits);
    let mut out = carry_out(&plan, limits);
    out.kept.splice(..0, plan.keep);
    out
}

fn root() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = fs::canonicalize(dir.path()).unwrap();
    (dir, path)
}

#[test]
fn removes_old_output_and_keeps_sources_recent_output_and_neighbours() {
    let (_guard, root) = root();
    let old = project(&root.join("old"), "debug", 500, 20);
    let triple = project(
        &root.join("cross"),
        "aarch64-linux-android/release",
        500,
        20,
    );
    let recent = project(&root.join("recent"), "debug", 500, 3);
    // Someone's own files beside the profile directories.
    write(&root.join("old/target/notes/measurements.csv"), 10);

    let report = run(&root, &limits());

    assert!(!old.exists() && !triple.exists());
    assert!(recent.join("deps/lib.rlib").exists());
    assert!(root.join("old/src/main.rs").exists());
    assert!(root.join("old/target/notes/measurements.csv").exists());
    assert!((1_000_000..1_100_000).contains(&report.freed()), "{report}");
    let left: Vec<_> = fs::read_dir(root.join("old/target")).unwrap().collect();
    assert_eq!(left.len(), 2, "nothing half-removed is left: {left:?}");
}

#[test]
fn a_plan_changes_nothing_and_says_what_would_go() {
    let (_guard, root) = root();
    let old = project(&root.join("old"), "debug", 2000, 20);
    let plan = planned(&root, &limits());
    assert!(old.join("deps/lib.rlib").exists());
    let text = plan.to_string();
    assert!(
        text.contains("remove     2 MB") && text.contains("unused for 20 days"),
        "{text}"
    );
    assert_eq!(carry_out(&plan, &limits()).freed(), plan.frees());
    assert!(!old.exists());
}

#[test]
fn only_what_was_shown_is_removed_and_not_if_used_meanwhile() {
    let (_guard, root) = root();
    let used = project(&root.join("used"), "debug", 500, 20);
    let unused = project(&root.join("unused"), "debug", 500, 20);
    let plan = planned(&root, &limits());
    assert_eq!(plan.remove.len(), 2);
    // While the question is open: a build in one, and another folder turns old.
    fs::write(used.join("deps/new.rlib"), "new").unwrap();
    let later = project(&root.join("later"), "debug", 500, 30);

    let out = carry_out(&plan, &limits());

    assert!(used.exists() && !unused.exists() && later.exists(), "{out}");
    assert_eq!(out.kept[0].1, "written to since");
}

#[test]
fn an_overgrown_folder_goes_though_it_is_used_daily() {
    let (_guard, root) = root();
    let big = project(&root.join("big"), "debug", 2000, 1);
    let small = project(&root.join("small"), "debug", 500, 5);
    let one = Limits {
        max_folder: 1_000_000,
        ..limits()
    };
    let report = run(&root, &one);
    assert!(!big.exists() && small.exists(), "{report}");
}

#[test]
fn the_total_limit_removes_the_least_recently_used_first() {
    let (_guard, root) = root();
    let a = project(&root.join("a"), "debug", 1000, 5);
    let b = project(&root.join("b"), "debug", 1000, 9);
    let c = project(&root.join("c"), "debug", 1000, 1);
    let two = Limits {
        max_bytes: 2_200_000,
        ..limits()
    };
    let report = run(&root, &two);
    assert!(a.exists() && !b.exists() && c.exists(), "{report}");
}

#[test]
fn a_full_disk_removes_only_as_much_as_needed() {
    let (_guard, root) = root();
    let old = project(&root.join("old"), "debug", 1000, 9);
    project(&root.join("newer"), "debug", 1000, 5);
    let want = Limits {
        min_free: 1_500_000,
        ..limits()
    };
    let plan = plan_at(&[root], &want, SystemTime::now(), &|_| Ok(1_000_000)).unwrap();
    let paths: Vec<_> = plan.remove.iter().map(|(d, _)| &d.path).collect();
    assert_eq!(paths, [&old]);
}

#[test]
fn leaves_a_running_build_alone_even_over_the_limit() {
    let (_guard, root) = root();
    let dir = project(&root.join("p"), "debug", 500, 20);
    let nothing = Limits {
        max_bytes: 0,
        ..limits()
    };
    for name in [".cargo-lock", ".cargo-build-lock"] {
        let lock = File::create(dir.join(name)).unwrap();
        age(&dir, 20);
        let then = fs::FileTimes::new().set_modified(SystemTime::now() - 20 * DAY);
        lock.set_times(then).unwrap();
        lock.lock().unwrap();
        let report = run(&root, &nothing);
        assert!(dir.join("deps/lib.rlib").exists());
        assert_eq!(report.kept[0].1, "a build is running", "{name}");
    }
    assert_eq!(run(&root, &nothing).removed.len(), 1);
}

#[test]
fn leaves_output_written_a_moment_ago_alone() {
    let (_guard, root) = root();
    let dir = project(&root.join("p"), "debug", 500, 0);
    let nothing = Limits {
        max_bytes: 0,
        ..limits()
    };
    let report = run(&root, &nothing);
    assert!(
        dir.exists() && report.kept[0].1.contains("min ago"),
        "{report}"
    );
}

#[test]
fn a_wrong_path_removes_nothing() {
    let (_guard, root) = root();
    let old = project(&root.join("old"), "debug", 500, 20);
    let missing = root.join("no-such-folder");
    let file = root.join("old/Cargo.toml");
    for wrong in [missing.clone(), file] {
        assert!(plan(&[wrong], &limits()).is_err());
    }
    assert!(plan(&[], &limits()).is_err());
    assert!(old.exists());
    // With a good folder beside it (a drive that is not plugged in, say), the
    // good one is still cleaned and the other is reported.
    let plan = plan(&[missing, root], &limits()).unwrap();
    assert_eq!((plan.warnings.len(), plan.remove.len()), (1, 1));
}

#[test]
fn ignores_everything_cargo_did_not_mark() {
    let (_guard, root) = root();
    // No tag, another tool's tag, and a tag above ordinary folders.
    let untagged = project(&root.join("untagged"), "debug", 500, 20);
    fs::remove_file(root.join("untagged/target/CACHEDIR.TAG")).unwrap();
    let foreign = project(&root.join("foreign"), "debug", 500, 20);
    let tag = root.join("foreign/target/CACHEDIR.TAG");
    fs::write(tag, TAG.replace("cargo", "uv")).unwrap();
    // A tag copied into a project: its folders are sources, not build output.
    let sources = root.join("sources");
    write(&sources.join("build/gen.rs"), 10);
    write(&sources.join("crates/a/Cargo.toml"), 10);
    fs::write(sources.join("CACHEDIR.TAG"), TAG).unwrap();
    // A whole checkout inside a build directory.
    let checkout = project(&root.join("holder"), "debug", 500, 20);
    write(&checkout.join("Cargo.toml"), 10);

    let report = run(&root, &limits());

    assert_eq!(report.removed.len(), 0, "{report}");
    assert!(untagged.exists() && foreign.exists() && checkout.join("Cargo.toml").exists());
    assert!(sources.join("build/gen.rs").exists());
}

#[test]
fn finishes_what_an_interrupted_run_left() {
    let (_guard, root) = root();
    project(&root.join("p"), "debug", 500, 3);
    let half = root.join("p/target/.build-disk-trash-1-release");
    write(&half.join("deps/x"), 10);
    run(&root, &limits());
    assert!(!half.exists());
}

#[cfg(unix)]
mod unix {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn never_follows_a_link_out_of_the_folder() {
        let (_guard, root) = root();
        let (_other_guard, outside) = super::root();
        let kept = project(&outside.join("p"), "debug", 500, 20);
        // Linked project, linked target, linked profile, link inside a profile.
        symlink(outside.join("p"), root.join("linked")).unwrap();
        fs::create_dir(root.join("a")).unwrap();
        symlink(outside.join("p/target"), root.join("a/target")).unwrap();
        fs::create_dir_all(root.join("b/target")).unwrap();
        fs::write(root.join("b/target/CACHEDIR.TAG"), TAG).unwrap();
        symlink(&kept, root.join("b/target/debug")).unwrap();
        let inside = project(&root.join("c"), "debug", 500, 20);
        symlink(outside.join("p/src"), inside.join("deps/src")).unwrap();

        let report = run(&root, &limits());

        assert_eq!(report.removed.len(), 1, "{report}");
        assert!(!inside.exists());
        assert!(kept.join("deps/lib.rlib").exists());
        assert!(outside.join("p/src/main.rs").exists());
    }

    #[test]
    fn hard_linked_binaries_count_once() {
        let (_guard, root) = root();
        let dir = project(&root.join("p"), "debug", 1000, 20);
        fs::hard_link(dir.join("deps/lib.rlib"), dir.join("app")).unwrap();
        let freed = run(&root, &limits()).freed();
        assert!((1_000_000..1_100_000).contains(&freed), "{freed}");
    }
}

/// Not a test: what the copy of this program below runs.
#[test]
#[ignore = "started by leaves_a_program_running_from_it_alone"]
fn sleeper() {
    std::thread::sleep(Duration::from_secs(60));
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn leaves_a_program_running_from_it_alone() {
    let (_guard, root) = root();
    let dir = project(&root.join("p"), "debug", 500, 20);
    let program = dir.join(format!("server{}", std::env::consts::EXE_SUFFIX));
    fs::copy(std::env::current_exe().unwrap(), &program).unwrap();
    let then = fs::FileTimes::new().set_modified(SystemTime::now() - 20 * DAY);
    let file = File::options().write(true).open(&program).unwrap();
    file.set_times(then).unwrap();
    drop(file);
    let mut server = std::process::Command::new(&program)
        .args(["--exact", "sleeper", "--ignored"])
        .spawn()
        .unwrap();
    // Running it read it, so only the total limit still asks for its removal.
    let nothing = Limits {
        max_bytes: 0,
        ..limits()
    };
    let report = run(&root, &nothing);
    server.kill().unwrap();
    server.wait().unwrap();
    assert!(report.kept[0].1.starts_with("in use"), "{report}");
    assert!(program.exists() && dir.join("deps/lib.rlib").exists());
    assert_eq!(run(&root, &nothing).removed.len(), 1);
}

#[cfg(windows)]
mod windows {
    use super::*;

    #[test]
    fn never_follows_a_junction_out_of_the_folder() {
        let (_guard, root) = root();
        let (_other_guard, outside) = super::root();
        let kept = project(&outside.join("p"), "debug", 500, 20);
        fs::create_dir_all(root.join("b/target")).unwrap();
        fs::write(root.join("b/target/CACHEDIR.TAG"), TAG).unwrap();
        for (link, to) in [
            (root.join("linked"), outside.join("p")),
            (root.join("b/target/debug"), kept.clone()),
        ] {
            let plain = |p: &Path| build_disk::shown(p).replace('/', "\\");
            let made = std::process::Command::new("cmd")
                .args(["/C", "mklink", "/J", &plain(&link), &plain(&to)])
                .status()
                .unwrap();
            assert!(made.success() && link.join("..").exists() && link.is_dir());
        }
        let report = run(&root, &limits());
        assert_eq!(report.removed.len(), 0, "{report}");
        assert!(kept.join("deps/lib.rlib").exists());
    }

    #[test]
    fn leaves_a_folder_with_an_open_file_whole() {
        let (_guard, root) = root();
        let dir = project(&root.join("p"), "debug", 500, 20);
        let open = File::open(dir.join("deps/lib.rlib")).unwrap();
        let report = run(&root, &limits());
        assert!(report.kept[0].1.starts_with("in use"), "{report}");
        assert!(dir.join("deps/lib.rlib").exists() && dir.join(".cargo-lock").exists());
        drop(open);
        assert_eq!(run(&root, &limits()).removed.len(), 1);
    }
}
