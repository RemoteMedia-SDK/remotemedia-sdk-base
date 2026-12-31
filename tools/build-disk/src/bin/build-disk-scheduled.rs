//! What the schedule starts: one run with the saved settings, which asks before
//! it removes anything unless the installer was told not to. A program of its own so that Windows opens no console window for it.
#![cfg_attr(windows, windows_subsystem = "windows")]

use std::process::ExitCode;

use build_disk::desktop::ask;
use build_disk::settings::{cargo_home, scheduled_run};

fn main() -> ExitCode {
    // The program is installed in `<cargo home>/bin`, and the scheduler's
    // environment may lack a CARGO_HOME set in a shell profile.
    let beside = std::env::current_exe()
        .ok()
        .and_then(|exe| Some(exe.parent()?.parent()?.join("build-disk")))
        .filter(|state| build_disk::settings::file(state).is_file());
    let state = match beside {
        Some(state) => Ok(state),
        None => cargo_home().map(|home| home.join("build-disk")),
    };
    match state.and_then(|state| scheduled_run(&state, &ask)) {
        Ok(_) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("build-disk: {e}");
            ExitCode::FAILURE
        }
    }
}
