//! What the add-project form's text field holds: a local repository path or a
//! git URL. Pure Rust: no GPUI.

use std::path::{Component, Path, PathBuf};

/// Why a typed folder cannot be used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FolderError {
    /// Nothing was typed.
    #[error("Enter a folder")]
    Empty,
    /// The path does not start at the root. The daemon works from its own
    /// directory, so a relative one would mean something else to it.
    #[error("{0} is not a full path; start it with / or ~/")]
    Relative(String),
}

/// Expands a leading `~` to `home`. Repeated leading separators after `~` are
/// collapsed, and any remaining rooted or drive-prefixed suffix stays as typed
/// so `home.join` never replaces `home`. Without a home, or for `~user/..`,
/// the text stays as typed.
pub(super) fn expand_home(text: &str, home: Option<&Path>) -> PathBuf {
    #[cfg(windows)]
    let rest = text
        .strip_prefix("~/")
        .or_else(|| text.strip_prefix(r"~\"))
        .map(|s| s.trim_start_matches(['/', '\\']));
    #[cfg(not(windows))]
    let rest = text.strip_prefix("~/").map(|s| s.trim_start_matches('/'));
    match (rest, home) {
        (Some(rest), Some(home))
            if !matches!(
                Path::new(rest).components().next(),
                Some(Component::Prefix(_) | Component::RootDir)
            ) =>
        {
            if rest.is_empty() {
                home.to_owned()
            } else {
                home.join(rest)
            }
        }
        (None, Some(home)) if text == "~" => home.to_owned(),
        _ => PathBuf::from(text),
    }
}

/// A folder typed (or picked) into a field, as the absolute path to send: a
/// leading `~` is the home directory, and anything not absolute after that is
/// refused here, in words, before the daemon has to.
///
/// # Errors
///
/// [`FolderError::Empty`] for no text, [`FolderError::Relative`] for a path
/// that does not start at the root.
pub fn folder_root(text: &str, home: Option<&Path>) -> Result<PathBuf, FolderError> {
    let text = text.trim();
    if text.is_empty() {
        return Err(FolderError::Empty);
    }
    let path = expand_home(text, home);
    if path.is_absolute() {
        Ok(path)
    } else {
        Err(FolderError::Relative(text.to_owned()))
    }
}

/// Where a project's repository is, as typed (or picked) in the form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectInput {
    /// A repository on this machine (an absolute path; a leading `~/` is
    /// expanded).
    Local(PathBuf),
    /// A repository to clone: `https://`, `ssh://`, `file://`, or the
    /// `git@host:owner/repo` form.
    Remote(String),
}

impl ProjectInput {
    /// Reads the field. `home` is the user's home directory, for `~`.
    ///
    /// URL-shaped text is a remote; anything else is a path. A relative path
    /// is still a path (the daemon refuses it with a message that says why),
    /// but empty text is nothing.
    #[must_use]
    pub fn parse(text: &str, home: Option<&Path>) -> Option<Self> {
        let text = text.trim();
        if text.is_empty() {
            return None;
        }
        if is_url(text) {
            return Some(Self::Remote(text.to_owned()));
        }
        Some(Self::Local(expand_home(text, home)))
    }

    /// The line under the field: what fleet will do with this.
    #[must_use]
    pub const fn describe(&self) -> &'static str {
        match self {
            Self::Local(_) => {
                "A local repository. Fleet mirrors it and never changes your checkout."
            }
            Self::Remote(_) => {
                "Fleet clones this into its own mirror; your machine's checkouts are not touched."
            }
        }
    }
}

/// `scheme://...` or the scp-like `user@host:path`.
fn is_url(text: &str) -> bool {
    is_url_for(text, cfg!(windows))
}

fn is_url_for(text: &str, windows_separators: bool) -> bool {
    if text.contains("://") {
        return true;
    }
    // `git@github.com:owner/repo.git`: an `@` before a `:` and no path
    // separator before either.
    match (text.find('@'), text.find(':')) {
        (Some(at), Some(colon)) if at < colon => {
            let prefix = &text[..colon];
            if windows_separators {
                !prefix.contains(['/', '\\'])
            } else {
                !prefix.contains('/')
            }
        }
        _ => false,
    }
}

/// The placeholder of the field.
pub const PLACEHOLDER: &str = "/path/to/repository or https://host/owner/repo.git";

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn parse(text: &str) -> Option<ProjectInput> {
        ProjectInput::parse(text, Some(Path::new("/Users/me")))
    }

    #[test]
    fn urls_are_remotes_and_paths_are_local() {
        for url in [
            "https://github.com/owner/repo.git",
            "ssh://git@host/owner/repo",
            "file:///srv/repo.git",
            "git@github.com:owner/repo.git",
            "  https://example.com/x.git \n",
        ] {
            assert_eq!(
                parse(url),
                Some(ProjectInput::Remote(url.trim().to_owned())),
                "{url}"
            );
        }
        for path in [
            "/work/repo",
            "/work/with@sign/and:colon",
            "dir@1/file:2",
            "relative/dir",
        ] {
            assert_eq!(
                parse(path),
                Some(ProjectInput::Local(path.into())),
                "{path}"
            );
        }
    }

    #[test]
    fn a_leading_tilde_is_the_home_directory() {
        assert_eq!(
            parse("~/Development/fleet"),
            Some(ProjectInput::Local("/Users/me/Development/fleet".into()))
        );
        assert_eq!(parse("~"), Some(ProjectInput::Local("/Users/me".into())));
        // Without a home it stays as typed, and the daemon says why not.
        assert_eq!(
            ProjectInput::parse("~/x", None),
            Some(ProjectInput::Local("~/x".into()))
        );
        // `~user/..` is not ours to expand.
        assert_eq!(
            parse("~other/x"),
            Some(ProjectInput::Local("~other/x".into()))
        );
    }

    #[test]
    fn a_typed_folder_is_expanded_and_must_be_absolute() {
        #[cfg(windows)]
        let (home_path, abs_path) = (Path::new(r"C:\Users\me"), Path::new(r"C:\data\canopy"));
        #[cfg(not(windows))]
        let (home_path, abs_path) = (Path::new("/Users/me"), Path::new("/data/canopy"));
        let home = Some(home_path);
        assert_eq!(
            folder_root("  ~/Library/Canopy ", home),
            Ok(home_path.join("Library/Canopy"))
        );
        assert_eq!(folder_root("~//repo", home), Ok(home_path.join("repo")));
        assert_eq!(
            ProjectInput::parse("~//repo", home),
            Some(ProjectInput::Local(home_path.join("repo")))
        );
        assert_eq!(folder_root("~", home), Ok(home_path.to_path_buf()));
        assert_eq!(
            folder_root(&abs_path.to_string_lossy(), home),
            Ok(abs_path.to_path_buf())
        );
        // Relative paths, and a tilde that cannot be expanded, are refused
        // before anything is sent.
        assert_eq!(
            folder_root("canopy-data", home),
            Err(FolderError::Relative("canopy-data".to_owned()))
        );
        assert_eq!(
            folder_root("~/x", None),
            Err(FolderError::Relative("~/x".to_owned()))
        );
        assert_eq!(
            folder_root("~other/x", home),
            Err(FolderError::Relative("~other/x".to_owned()))
        );
        assert_eq!(folder_root("  \n", home), Err(FolderError::Empty));
        assert!(
            FolderError::Relative("a".into())
                .to_string()
                .contains("start it with")
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_drive_paths_and_backslash_tilde_are_handled() {
        let home = Some(Path::new(r"C:\Users\me"));
        assert_eq!(
            folder_root(r"~\AppData\Roaming\Canopy", home),
            Ok(PathBuf::from(r"C:\Users\me\AppData\Roaming\Canopy"))
        );
        assert_eq!(
            folder_root(r"~\\repo", home),
            Ok(PathBuf::from(r"C:\Users\me\repo"))
        );
        assert_eq!(
            ProjectInput::parse(r"~\\repo", home),
            Some(ProjectInput::Local(PathBuf::from(r"C:\Users\me\repo")))
        );
        assert_eq!(
            folder_root(r"~/C:\repo", home),
            Err(FolderError::Relative(r"~/C:\repo".to_owned()))
        );
        assert_eq!(
            folder_root(r"~\\C:\repo", home),
            Err(FolderError::Relative(r"~\\C:\repo".to_owned()))
        );
        assert_eq!(
            ProjectInput::parse(r"~/C:\repo", home),
            Some(ProjectInput::Local(PathBuf::from(r"~/C:\repo")))
        );
        assert_eq!(
            ProjectInput::parse(r"~\\C:\repo", home),
            Some(ProjectInput::Local(PathBuf::from(r"~\\C:\repo")))
        );
        assert_eq!(
            ProjectInput::parse(r"C:\work\with@sign\repo", home),
            Some(ProjectInput::Local(PathBuf::from(
                r"C:\work\with@sign\repo"
            )))
        );
        assert_eq!(
            ProjectInput::parse(r"work\with@sign\and:colon", home),
            Some(ProjectInput::Local(PathBuf::from(
                r"work\with@sign\and:colon"
            )))
        );
        assert_eq!(
            ProjectInput::parse(r"dir@1\file:2", home),
            Some(ProjectInput::Local(PathBuf::from(r"dir@1\file:2")))
        );
    }

    #[test]
    fn scp_backslash_username_depends_on_platform_separators() {
        assert!(is_url_for(r"DOMAIN\user@host:repo", false));
        assert!(!is_url_for(r"DOMAIN\user@host:repo", true));
        assert!(!is_url_for("dir@1/file:2", false));
        assert!(!is_url_for("dir@1/file:2", true));
    }

    #[cfg(not(windows))]
    #[test]
    fn unix_scp_backslash_username_is_remote() {
        assert_eq!(
            parse(r"DOMAIN\user@host:repo"),
            Some(ProjectInput::Remote(r"DOMAIN\user@host:repo".to_owned()))
        );
    }

    #[test]
    fn nothing_typed_is_nothing() {
        assert_eq!(parse(""), None);
        assert_eq!(parse("   \n"), None);
    }
}
