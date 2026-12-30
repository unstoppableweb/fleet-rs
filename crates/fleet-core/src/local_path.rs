//! Shared local-path validation at client and daemon entry points.

use std::{io, path::Path};

/// Validates a local path before disk access or normalization.
///
/// # Errors
/// Returns `InvalidInput` (or `PermissionDenied` for non-fixed drives) when invalid.
pub fn check_local_path(p: &Path, abs: bool, fixed: bool) -> io::Result<()> {
    #[cfg(windows)]
    return crate::win_fs::check_local_path_windows(p, abs, fixed);
    #[cfg(not(windows))]
    {
        let _ = fixed;
        (!abs || p.is_absolute())
            .then_some(())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path must be absolute"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn windows_local_path_matrix_specific_reasons_and_zero_echo() {
        let p = Path::new;
        let msg = |s, a| check_local_path(p(s), a, false).unwrap_err().to_string();
        let e = msg("C://foo", false);
        assert!(e.contains("doubled separator") && !e.contains("not a URL") && !e.contains("foo"));
        let rows = concat!(
            r"https://user:pass@h/r=>not a URL|file://tok@h/r?s=1=>not a URL|",
            r"git@h:o/r=>not a URL|\\server\share=>UNC|//server/share=>UNC|",
            r"\\?\UNC\s\sh=>UNC|\\.\CON=>device or volume|\\?\Volume{1}\x=>device or volume|",
            r"C:rel=>drive-relative|C:\w\repo.=>dot or space|C:\w\repo =>dot or space|",
            r"C:\w\CON=>reserved device|C:\w\a:b=>colon|C:\w\a?b=>invalid character|",
            r"\\?\C:\w\..\x=>relative segment"
        );
        for row in rows.split('|') {
            let (raw, want) = row.split_once("=>").unwrap();
            let m = msg(raw, false);
            assert!(m.contains(want) && !m.contains(raw), "{raw} -> {m}");
        }
        assert!(msg(r"rel\a", true).contains("absolute local Windows drive path"));
        assert!(check_local_path(p(r"C:\work\a@b"), true, false).is_ok());
        assert!(check_local_path(p(r"work\a@b"), false, false).is_ok());
    }

    #[cfg(not(windows))]
    #[test]
    fn non_windows_local_path_preserves_at_colon_and_trailing_dot() {
        let p = Path::new("/tmp/a@b:1.");
        assert!(check_local_path(p, true, true).is_ok());
        assert!(check_local_path(Path::new("rel/a@b:1."), false, false).is_ok());
        assert!(check_local_path(Path::new("rel/a@b:1."), true, false).is_err());
    }
}
