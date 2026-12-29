//! Argument parsing and validation: strings from the model become typed,
//! bounded values (or an actionable [`ToolError`]).

use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use fleet_protocol::{MAX_IDEMPOTENCY_KEY_LEN, PageRequest, RequestMeta};

use crate::error::ToolError;
use crate::options::Limits;

/// Parses a typed id, naming the expected shape on failure.
pub(crate) fn parse_id<T>(what: &str, prefix: &str, raw: &str) -> Result<T, ToolError>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    raw.trim().parse().map_err(|e| {
        ToolError::invalid(format!(
            "`{what}` must be a {what} id like `{prefix}_…` ({e}); got `{}`",
            crate::format::clip(raw, 40)
        ))
    })
}

pub(crate) fn parse_opt_id<T>(
    what: &str,
    prefix: &str,
    raw: Option<&str>,
) -> Result<Option<T>, ToolError>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    raw.map(|r| parse_id(what, prefix, r)).transpose()
}

/// A forward page request: `limit` clamped to `1..=max_page`, empty cursor =
/// first page.
pub(crate) fn page(limit: Option<u32>, cursor: Option<String>, limits: &Limits) -> PageRequest {
    PageRequest {
        limit: limit
            .unwrap_or(limits.default_page)
            .clamp(1, limits.max_page),
        after: cursor.filter(|c| !c.is_empty()),
    }
}

/// An optional idempotency key as request metadata.
pub(crate) fn meta(key: Option<String>) -> Result<RequestMeta, ToolError> {
    let Some(key) = key else {
        return Ok(RequestMeta::default());
    };
    let key = key.trim();
    if key.is_empty() || key.len() > MAX_IDEMPOTENCY_KEY_LEN {
        return Err(ToolError::invalid(format!(
            "`idempotency_key` must be 1-{MAX_IDEMPOTENCY_KEY_LEN} bytes"
        )));
    }
    Ok(RequestMeta::idempotent(key))
}

/// A wait budget in seconds, defaulted and clamped to `1s..=max_wait`.
pub(crate) fn wait_budget(timeout_s: Option<u64>, limits: &Limits) -> Duration {
    timeout_s.map_or(limits.default_wait, |s| {
        Duration::from_secs(s.max(1)).min(limits.max_wait)
    })
}

/// A non-empty text argument.
pub(crate) fn non_empty(name: &str, value: String) -> Result<String, ToolError> {
    if value.trim().is_empty() {
        Err(ToolError::invalid(format!("`{name}` must not be empty")))
    } else {
        Ok(value)
    }
}

/// An optional text argument; blank counts as absent.
pub(crate) fn opt_text(value: Option<String>) -> Option<String> {
    value.filter(|v| !v.trim().is_empty())
}

/// An absolute filesystem path (a relative one would resolve against the MCP
/// server's own cwd, which the caller cannot see).
pub(crate) fn absolute_path(name: &str, value: &str) -> Result<PathBuf, ToolError> {
    #[cfg(windows)]
    fleet_core::check_local_path(std::path::Path::new(value), true, false)
        .map_err(|e| ToolError::invalid(format!("`{name}` must be an absolute path: {e}")))?;
    let path = PathBuf::from(value.trim());
    if path.is_absolute() {
        Ok(path)
    } else {
        Err(ToolError::invalid(format!(
            "`{name}` must be an absolute path; got `{}`",
            crate::format::clip(value, 80)
        )))
    }
}

/// Files to attach to a message: absolute paths, at most
/// [`MAX_PER_MESSAGE`](fleet_core::attachment::MAX_PER_MESSAGE) of them.
/// The daemon checks the files themselves.
pub(crate) fn attachment_paths(
    values: &[String],
) -> Result<Vec<fleet_core::attachment::AttachmentRequest>, ToolError> {
    use fleet_core::attachment::{AttachmentRequest, MAX_PER_MESSAGE};
    if values.len() > MAX_PER_MESSAGE {
        return Err(ToolError::invalid(format!(
            "`attachments` lists {} files; a message can carry at most {MAX_PER_MESSAGE}",
            values.len()
        )));
    }
    values
        .iter()
        .map(|v| absolute_path("attachments", v).map(AttachmentRequest::new))
        .collect()
}

/// Where a project comes from: exactly one of `path` / `url`.
pub(crate) fn project_source(
    path: Option<&str>,
    url: Option<&str>,
) -> Result<fleet_core::model::ProjectSource, ToolError> {
    use fleet_core::model::ProjectSource;
    match (
        path.filter(|p| !p.trim().is_empty()),
        url.filter(|u| !u.trim().is_empty()),
    ) {
        (Some(path), None) => Ok(ProjectSource::Local {
            path: absolute_path("path", path)?,
        }),
        (None, Some(url)) => Ok(ProjectSource::Remote {
            url: url.trim().to_owned(),
        }),
        (Some(_), Some(_)) => Err(ToolError::invalid("give either `path` or `url`, not both")),
        (None, None) => Err(ToolError::invalid(
            "give `path` (a local repository) or `url` (a git remote)",
        )),
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::SessionId;
    use fleet_core::model::ProjectSource;

    use super::*;

    #[test]
    fn ids_are_parsed_or_explained() {
        let id = SessionId::new();
        assert_eq!(
            parse_id::<SessionId>("session", "ses", &format!(" {id} ")).unwrap(),
            id
        );
        let err = parse_id::<SessionId>("session", "ses", "wt_nope").unwrap_err();
        let msg = err.message();
        assert!(msg.contains("ses_"), "{msg}");
        assert!(msg.contains("wt_nope"), "{msg}");
    }

    #[test]
    fn page_is_clamped_and_blank_cursor_is_first_page() {
        let limits = Limits::default();
        assert_eq!(page(None, None, &limits).limit, 50);
        assert_eq!(page(Some(0), None, &limits).limit, 1);
        assert_eq!(page(Some(10_000), None, &limits).limit, 200);
        assert_eq!(page(Some(5), Some(String::new()), &limits).after, None);
        assert_eq!(
            page(Some(5), Some("abc".into()), &limits).after.as_deref(),
            Some("abc")
        );
    }

    #[test]
    fn idempotency_key_is_validated() {
        assert!(meta(None).unwrap().is_empty());
        assert_eq!(
            meta(Some(" k1 ".into()))
                .unwrap()
                .idempotency_key
                .as_deref(),
            Some("k1")
        );
        assert!(meta(Some("  ".into())).is_err());
        assert!(meta(Some("x".repeat(MAX_IDEMPOTENCY_KEY_LEN + 1))).is_err());
    }

    #[test]
    fn wait_budget_defaults_and_clamps() {
        let limits = Limits::default();
        assert_eq!(wait_budget(None, &limits), Duration::from_secs(60));
        assert_eq!(wait_budget(Some(0), &limits), Duration::from_secs(1));
        assert_eq!(wait_budget(Some(5), &limits), Duration::from_secs(5));
        assert_eq!(wait_budget(Some(86_400), &limits), Duration::from_secs(600));
    }

    #[test]
    fn project_source_needs_exactly_one_origin() {
        #[cfg(windows)]
        let abs_repo = r"C:\repo";
        #[cfg(not(windows))]
        let abs_repo = "/repo";

        assert!(matches!(
            project_source(Some(abs_repo), None).unwrap(),
            ProjectSource::Local { .. }
        ));
        assert!(matches!(
            project_source(None, Some("https://example.com/r.git")).unwrap(),
            ProjectSource::Remote { .. }
        ));
        assert!(project_source(Some(abs_repo), Some("https://x")).is_err());
        assert!(project_source(None, None).is_err());
        assert!(project_source(Some("  "), None).is_err());
        let err = project_source(Some("relative/dir"), None).unwrap_err();
        assert!(err.message().contains("absolute"));

        #[cfg(windows)]
        {
            assert!(matches!(
                project_source(Some("C:/repo/sub"), None).unwrap(),
                ProjectSource::Local { .. }
            ));
            for rel in ["/repo", r"\repo", "C:relative"] {
                let err = project_source(Some(rel), None).unwrap_err();
                assert!(
                    err.message().contains("absolute"),
                    "{rel}: {}",
                    err.message()
                );
            }
            let att = attachment_paths(&[r"C:\tmp\a.txt".into(), "C:/tmp/b.txt".into()]).unwrap();
            assert_eq!(att.len(), 2);
            assert!(attachment_paths(&["/tmp/a.txt".into()]).is_err());
        }
    }

    #[test]
    fn text_helpers() {
        assert!(non_empty("text", "  ".into()).is_err());
        assert_eq!(non_empty("text", "hi".into()).unwrap(), "hi");
        assert_eq!(opt_text(Some(" ".into())), None);
        assert_eq!(opt_text(Some("x".into())), Some("x".into()));
    }

    #[test]
    fn absolute_path_checks_windows_pre_trim_and_keeps_non_windows() {
        #[cfg(windows)]
        for raw in [r"C:\work\repo ", r"\\server\share", "https://tok@h/r"] {
            let (e, b) = (
                absolute_path("path", raw).unwrap_err(),
                ["tok", "server", "repo"],
            );
            assert!(b.iter().all(|s| !e.message().contains(s)));
        }
        #[cfg(not(windows))]
        assert_eq!(
            absolute_path("path", "/tmp/a@b:1.").unwrap(),
            PathBuf::from("/tmp/a@b:1.")
        );
    }
}
