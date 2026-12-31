//! Keeps the cargo build directories of a machine under a size and age limit.
//!
//! [`clean`] finds build output and removes what was agreed to; [`install`] sets
//! the machine up so that nobody has to run it by hand.

pub mod clean;
pub mod desktop;
pub mod install;
pub mod settings;

/// `1.5 GB`, `320 MB`: powers of 1000, as disk sizes are usually given.
pub fn size(bytes: u64) -> String {
    match bytes {
        b if b >= 1_000_000_000 => format!("{:.1} GB", b as f64 / 1e9),
        b => format!("{:.0} MB", b as f64 / 1e6),
    }
}

/// A path as the user would type it: without Windows' `\\?\` prefix.
pub fn shown(path: &std::path::Path) -> String {
    let s = path.display().to_string();
    match s.strip_prefix(r"\\?\") {
        Some(rest) if !rest.starts_with("UNC\\") => rest.to_string(),
        _ => s,
    }
}
