//! What the operating system is asked for beyond files.

use std::path::PathBuf;

use crate::clean::Plan;

/// Where to look for build directories when nobody says: the home directory,
/// and on Windows every other fixed drive, since projects there often live
/// outside it.
pub fn default_roots() -> Vec<PathBuf> {
    let home = std::env::home_dir();
    let mut roots: Vec<PathBuf> = home.iter().cloned().collect();
    #[cfg(windows)]
    roots.extend(
        system::fixed_drives()
            .into_iter()
            .filter(|d| !home.as_ref().is_some_and(|h| h.starts_with(d))),
    );
    roots.dedup();
    roots
}

/// Asks the person at the screen whether `plan` may be carried out. `None` if
/// this system gives a scheduled program no way to ask.
pub fn ask(plan: &Plan) -> Option<bool> {
    #[cfg(windows)]
    return Some(system::yes_or_no(
        "Remove unused cargo build output?",
        &question(plan),
    ));
    #[cfg(not(windows))]
    {
        let _ = plan;
        None
    }
}

/// The plan, short enough for a dialog box.
#[cfg_attr(not(windows), allow(dead_code))]
fn question(plan: &Plan) -> String {
    const LINES: usize = 12;
    let mut text = String::new();
    for (dir, why) in plan.remove.iter().take(LINES) {
        let (size, path) = (crate::size(dir.bytes), crate::shown(&dir.path));
        text += &format!("{size}   {path}\n            {why}\n");
    }
    if let Some(more) = plan.remove.len().checked_sub(LINES).filter(|n| *n > 0) {
        text += &format!("and {more} more\n");
    }
    let total = crate::size(plan.frees());
    text + &format!(
        "\nThis frees {total}. Sources are not touched; cargo builds the rest again when needed."
    )
}

#[cfg(windows)]
mod system {
    use std::os::windows::ffi::OsStrExt;
    use std::path::PathBuf;

    #[link(name = "user32")]
    extern "system" {
        fn MessageBoxW(owner: isize, text: *const u16, title: *const u16, kind: u32) -> i32;
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn GetLogicalDrives() -> u32;
        fn GetDriveTypeW(root: *const u16) -> u32;
    }

    fn wide(text: &str) -> Vec<u16> {
        std::ffi::OsStr::new(text)
            .encode_wide()
            .chain([0])
            .collect()
    }

    pub fn yes_or_no(title: &str, text: &str) -> bool {
        const YES_NO: u32 = 0x4;
        const QUESTION: u32 = 0x20;
        const DEFAULT_NO: u32 = 0x100;
        const FOREGROUND: u32 = 0x1_0000;
        const ANSWER_YES: i32 = 6;
        let (title, text) = (wide(title), wide(text));
        let kind = YES_NO | QUESTION | DEFAULT_NO | FOREGROUND;
        // SAFETY: both strings end in a zero and outlive the call; no owner.
        unsafe { MessageBoxW(0, text.as_ptr(), title.as_ptr(), kind) == ANSWER_YES }
    }

    pub fn fixed_drives() -> Vec<PathBuf> {
        const FIXED: u32 = 3;
        // SAFETY: takes nothing and returns a bit per drive letter.
        let present = unsafe { GetLogicalDrives() };
        (0..26u8)
            .filter(|n| present & (1 << n) != 0)
            .map(|n| format!("{}:\\", char::from(b'A' + n)))
            // SAFETY: the string ends in a zero and outlives the call.
            .filter(|root| unsafe { GetDriveTypeW(wide(root).as_ptr()) } == FIXED)
            .map(PathBuf::from)
            .collect()
    }
}
