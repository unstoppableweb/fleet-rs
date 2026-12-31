use compact_str::CompactString;
use std::{
    fmt,
    hash::{Hash, Hasher},
};

/// GitHub identity. `new` normalizes ASCII case; public field construction is
/// also supported, and equality/hash remain ASCII case insensitive. Display
/// preserves the stored spelling; GitHub owner/repository names are ASCII.
#[derive(Debug, Clone)]
pub struct RepoId {
    pub owner: CompactString,
    pub name: CompactString,
}
impl RepoId {
    pub fn new(owner: impl AsRef<str>, name: impl AsRef<str>) -> Self {
        Self {
            owner: owner.as_ref().to_ascii_lowercase().into(),
            name: name.as_ref().to_ascii_lowercase().into(),
        }
    }
}
impl PartialEq for RepoId {
    fn eq(&self, rhs: &Self) -> bool {
        self.owner.eq_ignore_ascii_case(&rhs.owner) && self.name.eq_ignore_ascii_case(&rhs.name)
    }
}
impl Eq for RepoId {}
impl Hash for RepoId {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.owner.len().hash(state);
        for byte in self.owner.bytes() {
            byte.to_ascii_lowercase().hash(state);
        }
        self.name.len().hash(state);
        for byte in self.name.bytes() {
            byte.to_ascii_lowercase().hash(state);
        }
    }
}
impl fmt::Display for RepoId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.owner, self.name)
    }
}

/// Recognizes github.com remotes only, with strict authority and path parsing.
pub fn parse_github_remote(url: &str) -> Option<RepoId> {
    // Canopy lib/github-pr.ts:643-659; add ssh:// and git:// forms while
    // checking the entire authority rather than accepting a hostname prefix.
    let path = if let Some(path) = url.strip_prefix("git@github.com:") {
        path
    } else {
        let (scheme, rest) = url.split_once("://")?;
        if !matches!(scheme, "https" | "ssh" | "git") {
            return None;
        }
        let (authority, path) = rest.split_once('/')?;
        let host = match scheme {
            "https" => authority
                .rsplit_once('@')
                .map_or(authority, |(_, host)| host),
            "ssh" => authority.strip_prefix("git@")?,
            "git" => authority,
            _ => return None,
        };
        let host = if scheme == "ssh" {
            host.strip_suffix(":22").unwrap_or(host)
        } else {
            host
        };
        if !host.eq_ignore_ascii_case("github.com") {
            return None;
        }
        path
    };
    let path = path.strip_suffix('/').unwrap_or(path);
    let (owner, name) = path.split_once('/')?;
    let name = name.strip_suffix(".git").unwrap_or(name);
    let valid = |part: &str| {
        !part.is_empty()
            && part != "."
            && part != ".."
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    (valid(owner) && valid(name)).then(|| RepoId::new(owner, name))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn remote_table() {
        for input in [
            "https://github.com/Acme/Widgets",
            "https://user@github.com/acme/widgets.git/",
            "https://***@github.com/acme/widgets",
            "git@github.com:acme/widgets.git",
            "ssh://git@github.com:22/acme/widgets.git",
            "ssh://git@github.com/acme/widgets",
            "git://github.com/acme/widgets",
        ] {
            assert_eq!(
                parse_github_remote(input),
                Some(RepoId::new("acme", "widgets")),
                "{input}"
            );
        }
        for input in [
            "http://github.com/acme/widgets",
            "https://github.com.evil/acme/widgets",
            "https://gitlab.com/acme/widgets",
            "ssh://git@github.com:23/acme/widgets",
            "https://github.com/acme/widgets/extra",
            "https://github.com/acme/widgets?foo",
            "https://github.com/acme//",
            "git://user@github.com/acme/widgets",
            "ssh://github.com/acme/widgets",
            "https://github.com/acme/..",
        ] {
            assert_eq!(parse_github_remote(input), None, "{input}");
        }
    }
    #[test]
    fn public_fields_preserve_case_insensitive_identity() {
        use std::collections::HashSet;
        let a = RepoId {
            owner: "Acme".into(),
            name: "Widgets".into(),
        };
        let mut repos = HashSet::new();
        repos.insert(a);
        assert!(repos.contains(&RepoId::new("ACME", "widgets")));
    }
}
