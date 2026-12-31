//! Attachments end to end through `Kernel::handle` with the fake harness:
//! files are checked and copied into the session's folder, the transcript
//! keeps their metadata, refusals leave nothing behind, uploads are staged
//! and moved, and folders go with the worktree.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration tests: a failed step should panic with its message"
)]

use crate::test_tempdir as tempfile;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use fleet_core::attachment::{
    AttachmentKind, AttachmentRequest, MAX_FILE_BYTES, MAX_PER_MESSAGE, MAX_STAGED_BYTES,
    MAX_STAGED_PER_SESSION,
};
use fleet_core::event::{ContentBlock, Item, ItemBody, Role, TurnInput};
use fleet_core::model::{HarnessKind, HarnessRef, ProjectSource, Session};
use fleet_core::{SessionId, WorktreeId};
use fleet_daemon::ctx::RequestCtx;
use fleet_daemon::{DaemonConfig, DriverRegistry, Kernel, Paths, ServiceError};
use fleet_harness::fake::{FakeConfig, FakeDriver};
use fleet_proc::Supervisor;
use fleet_protocol::StagedAttachment;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::page::PageRequest;
use fleet_protocol::request::{CreateSession, RequestBody, StopScope};
use fleet_protocol::response::ResponseBody;
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);
const PNG: [u8; 12] = [0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 13];
/// A turn of ~12 s (the fake splits the echo into 8 chunks).
const BUSY: &str = "fake:chunks=8,interval_ms=1500";

struct Rig {
    kernel: Arc<Kernel>,
    home: PathBuf,
    /// The person's own files.
    files: TempDir,
    /// Turns accepted so far.
    sent: std::cell::Cell<u64>,
    _tmp: TempDir,
}

async fn rig() -> Rig {
    rig_with_drivers(DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default()))))
        .await
}

async fn rig_with_drivers(drivers: DriverRegistry) -> Rig {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let home = root.join("fleet");
    let kernel = fleet_daemon::test_support::open(
        Paths::new(&home),
        DaemonConfig::default(),
        drivers,
        Supervisor::new(),
    )
    .await
    .expect("kernel opens");
    Rig {
        kernel,
        home,
        files: TempDir::new().unwrap(),
        sent: std::cell::Cell::new(0),
        _tmp: tmp,
    }
}

fn create_req(cwd: &Path, agent: Option<&str>) -> CreateSession {
    CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        speed: None,
        mcp_servers: None,
        harness: HarnessRef {
            kind: HarnessKind::Fake,
            agent: agent.map(Into::into),
        },
        worktree: None,
        cwd: Some(cwd.to_owned()),
        model: None,
        reasoning_effort: None,
        permission_mode: None,
        endpoint: None,
        title: None,
        no_endpoint: false,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: None,
    }
}

impl Rig {
    async fn create(&self, agent: Option<&str>) -> Session {
        self.kernel
            .sessions
            .create(
                &RequestCtx::internal(),
                create_req(self.files.path(), agent),
            )
            .await
            .expect("create")
    }

    fn file(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.files.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        path.canonicalize().unwrap()
    }

    fn dir(&self, session: SessionId) -> PathBuf {
        self.home.join("attachments").join(session.to_string())
    }

    /// The files in the session's folder (not `staged/`), sorted.
    fn stored(&self, session: SessionId) -> Vec<String> {
        let Ok(entries) = std::fs::read_dir(self.dir(session)) else {
            return Vec::new();
        };
        #[cfg(not(windows))]
        let keep = |e: &std::fs::DirEntry| e.path().is_file();
        #[cfg(windows)]
        let keep = |e: &std::fs::DirEntry| e.path().is_file() && e.file_name() != ".staged.lock";
        let mut names: Vec<String> = entries
            .flatten()
            .filter(keep)
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    fn staged(&self, session: SessionId) -> usize {
        std::fs::read_dir(self.dir(session).join("staged")).map_or(0, Iterator::count)
    }

    async fn send(
        &self,
        session: SessionId,
        text: &str,
        files: impl IntoIterator<Item = AttachmentRequest>,
    ) -> Result<ResponseBody, ServiceError> {
        let sent = self
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::SendTurn {
                    if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
                    options: fleet_protocol::request::SendOptions::default(),
                    session,
                    input: TurnInput::text(text).with_attachments(files),
                    source_label: None,
                },
            )
            .await;
        if sent.is_ok() {
            self.sent.set(self.sent.get() + 1);
        }
        sent
    }

    async fn stage(
        &self,
        session: SessionId,
        name: &str,
        data: Vec<u8>,
    ) -> Result<StagedAttachment, ServiceError> {
        match self
            .kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::StageAttachment {
                    session,
                    name: name.into(),
                    data,
                },
            )
            .await?
        {
            ResponseBody::AttachmentStaged(staged) => Ok(staged),
            other => panic!("unexpected {other:?}"),
        }
    }

    async fn discard(&self, session: SessionId) -> Result<ResponseBody, ServiceError> {
        self.kernel
            .handle(
                &RequestCtx::internal(),
                RequestBody::DiscardStagedUploads { session },
            )
            .await
    }

    /// Waits until every turn sent so far has ended.
    async fn wait_idle(&self, session: SessionId) {
        let start = Instant::now();
        loop {
            let stats = self.kernel.sessions.stats();
            if stats.turns_ended >= self.sent.get() && stats.counters.running == 0 {
                return;
            }
            let state = self.kernel.sessions.get(session).await.unwrap().state;
            assert!(start.elapsed() < WAIT, "turn did not end: {state:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn user_items(&self, session: SessionId) -> Vec<Vec<ContentBlock>> {
        let page = self
            .kernel
            .sessions
            .transcript(
                session,
                PageRequest {
                    limit: 100,
                    after: None,
                },
            )
            .await
            .unwrap();
        page.items
            .into_iter()
            .filter_map(|item: Item| match item.body {
                ItemBody::Message {
                    role: Role::User,
                    content,
                } => Some(content),
                _ => None,
            })
            .collect()
    }
}

fn invalid(result: Result<ResponseBody, ServiceError>, says: &str) {
    let error = result.expect_err("refused");
    assert_eq!(error.code, ErrorCode::InvalidRequest, "{error:?}");
    assert!(
        error.message.contains(says),
        "{:?} lacks {says:?}",
        error.message
    );
}

#[tokio::test]
async fn initial_prompt_checks_references_and_copies_files_before_dispatch() {
    let rig = rig().await;
    let protected = rig.home.join("synthetic-protected");
    std::fs::write(&protected, b"fixture").unwrap();
    let mut request = create_req(rig.files.path(), None);
    let uri = url::Url::from_file_path(&protected).unwrap().to_string();
    request.initial_prompt = Some(TurnInput::blocks(vec![ContentBlock::resource(uri)]));
    let result = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request.clone())
        .await;
    assert!(result.is_err_and(|error| error.code == ErrorCode::InvalidRequest));
    assert_eq!(rig.kernel.sessions.stats().counters.total, 0);
    assert_eq!(rig.kernel.sessions.stats().item_upserts, 0);

    let ordinary = rig.file("ordinary.txt", b"synthetic attachment");
    request.initial_prompt = Some(
        TurnInput::text("synthetic first turn")
            .with_attachments([AttachmentRequest::new(ordinary)]),
    );
    let session = rig
        .kernel
        .sessions
        .create(&RequestCtx::internal(), request)
        .await
        .unwrap();
    rig.sent.set(1);
    rig.wait_idle(session.id).await;
    assert_eq!(rig.stored(session.id), ["ordinary.txt"]);
    assert!(
        rig.user_items(session.id)
            .await
            .iter()
            .flatten()
            .any(|block| block.as_attachment().is_some())
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn process_files_do_not_become_attachments() {
    let rig = rig().await;
    let session = rig.create(None).await;
    let result = rig
        .send(
            session.id,
            "synthetic",
            [AttachmentRequest::new("/proc/self/comm")],
        )
        .await;
    invalid(result, "filesystem");
    assert_eq!(rig.stored(session.id), Vec::<String>::new());
}

#[tokio::test]
async fn initial_copies_follow_the_provider_dispatch_disposition() {
    let rig = rig().await;
    let source = rig.file("note", b"synthetic");
    for (agent, keep) in [
        ("fake:ambiguous_implement=2", true),
        ("fake:busy_implement=1", false),
    ] {
        let mut request = create_req(rig.files.path(), Some(agent));
        request.initial_prompt = Some(
            TurnInput::text(fleet_core::plan::IMPLEMENT_PROMPT)
                .with_attachments([AttachmentRequest::new(&source)]),
        );
        let session = rig
            .kernel
            .sessions
            .create(&RequestCtx::internal(), request)
            .await
            .unwrap();
        assert_eq!(rig.dir(session.id).join("note").is_file(), keep);
    }
}

#[tokio::test]
async fn attached_files_are_copied_and_the_transcript_keeps_their_metadata() {
    let r = rig().await;
    let s = r.create(None).await;
    let shot = r.file("Screen Shot 1.png", &PNG);
    let notes = r.file("notes.md", b"# todo\n");
    r.send(
        s.id,
        "look at these",
        [
            AttachmentRequest::new(&shot),
            AttachmentRequest::new(&notes),
        ],
    )
    .await
    .expect("sent");
    r.wait_idle(s.id).await;

    // Copies with Canopy's safe names, byte for byte; the originals stay.
    assert_eq!(r.stored(s.id), ["notes.md", "screen-shot-1.png"]);
    let dir = r.dir(s.id).canonicalize().unwrap();
    assert_eq!(std::fs::read(dir.join("screen-shot-1.png")).unwrap(), PNG);
    assert!(shot.exists() && notes.exists());

    // The user item: the text, then each attached block with the daemon's
    // metadata, pointing at the copy.
    let users = r.user_items(s.id).await;
    let content = users.last().expect("a user item");
    assert_eq!(
        content[0],
        ContentBlock::Text {
            text: "look at these".into()
        }
    );
    let attached: Vec<_> = content
        .iter()
        .filter_map(ContentBlock::as_attachment)
        .collect();
    assert_eq!(attached.len(), 2);
    let (path, image) = &attached[0];
    #[cfg(not(windows))]
    assert_eq!(Path::new(path.as_ref()), dir.join("screen-shot-1.png"));
    #[cfg(windows)]
    {
        let actual = Path::new(path.as_ref()).canonicalize().unwrap();
        assert_eq!(actual, dir.join("screen-shot-1.png"));
    }
    assert_eq!(
        (
            image.name.as_str(),
            image.kind,
            image.mime.as_str(),
            image.size
        ),
        ("Screen Shot 1.png", AttachmentKind::Image, "image/png", 12)
    );
    let (_, file) = &attached[1];
    assert_eq!(
        (file.name.as_str(), file.kind, file.mime.as_str(), file.size),
        ("notes.md", AttachmentKind::File, "text/markdown", 7)
    );

    // The same name again gets a suffix; a sent copy can be attached again
    // without another copy.
    r.send(
        s.id,
        "again",
        [
            AttachmentRequest::new(&notes),
            AttachmentRequest::new(dir.join("notes.md")),
        ],
    )
    .await
    .expect("sent");
    r.wait_idle(s.id).await;
    assert_eq!(
        r.stored(s.id),
        ["notes-2.md", "notes.md", "screen-shot-1.png"]
    );
}

#[tokio::test]
async fn a_sent_file_named_staged_does_not_block_later_sends() {
    let r = rig().await;
    let session = r.create(None).await.id;
    for name in ["staged", "note"] {
        let path = r.file(name, name.as_bytes());
        r.send(session, "send a file", [AttachmentRequest::new(path)])
            .await
            .expect("sent");
        r.wait_idle(session).await;
    }
    assert_eq!(r.stored(session), ["note", "staged"]);
}

#[tokio::test]
async fn files_that_cannot_be_attached_are_refused_and_nothing_is_left() {
    let r = rig().await;
    let s = r.create(None).await;
    let ok = r.file("ok.txt", b"fine");
    let folder = r.files.path().join("folder");
    std::fs::create_dir(&folder).unwrap();
    let one = |path: PathBuf| [AttachmentRequest::new(&ok), AttachmentRequest::new(path)];

    invalid(r.send(s.id, "x", one(folder.clone())).await, "is a folder");
    invalid(
        r.send(s.id, "x", one(PathBuf::from("relative.txt"))).await,
        "must be absolute",
    );
    invalid(
        r.send(s.id, "x", one(r.files.path().join("missing.txt")))
            .await,
        "cannot attach",
    );
    // fleet's own data: the database, another session's folder.
    invalid(
        r.send(s.id, "x", one(r.home.join("fleet.db"))).await,
        "fleet's data folder",
    );
    // A link to a folder is a folder.
    #[cfg(unix)]
    {
        let link = r.files.path().join("link-to-folder");
        std::os::unix::fs::symlink(&folder, &link).unwrap();
        invalid(r.send(s.id, "x", one(link)).await, "is a folder");
    }
    // Over the per-file limit (a sparse file).
    let big = r.files.path().join("big.bin");
    std::fs::File::create(&big)
        .unwrap()
        .set_len(MAX_FILE_BYTES + 1)
        .unwrap();
    invalid(r.send(s.id, "x", one(big)).await, "at most 32.0 MB");
    // Too many.
    let many = (0..=MAX_PER_MESSAGE).map(|_| AttachmentRequest::new(&ok));
    invalid(r.send(s.id, "x", many).await, "at most 10");
    // Metadata only the daemon sets.
    let forged = RequestBody::SendTurn {
        if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
        options: fleet_protocol::request::SendOptions::default(),
        session: s.id,
        input: TurnInput::blocks(vec![ContentBlock::attached(
            "/etc/hosts",
            fleet_core::attachment::Attachment {
                name: "hosts".into(),
                kind: AttachmentKind::File,
                mime: "text/plain".into(),
                size: 1,
            },
        )]),
        source_label: None,
    };
    invalid(
        r.kernel.handle(&RequestCtx::internal(), forged).await,
        "set by the daemon",
    );

    // Every refusal removed the copy of `ok.txt` it had made.
    assert!(r.stored(s.id).is_empty(), "{:?}", r.stored(s.id));
    assert_eq!(r.user_items(s.id).await.len(), 0);

    // A link to a file attaches the file it points at.
    #[cfg(unix)]
    {
        let link = r.files.path().join("link.txt");
        std::os::unix::fs::symlink(&ok, &link).unwrap();
        r.send(s.id, "x", [AttachmentRequest::new(link)])
            .await
            .expect("sent");
        r.wait_idle(s.id).await;
        assert_eq!(r.stored(s.id), ["ok.txt"]);
    }
}

// Tests Unix move-then-verify rollback into .operations; Windows verifies before move.
#[cfg(unix)]
#[tokio::test]
async fn promotion_uses_the_selected_entry() {
    let root = TempDir::new().unwrap();
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    let session = SessionId::new();
    store.set_claim_hook(|path, isolated| {
        if !isolated {
            std::fs::rename(path, path.with_extension("saved")).unwrap();
            std::fs::write(path, b"other").unwrap();
        } else if path.to_string_lossy().ends_with("occupied") {
            std::fs::write(path, b"later").unwrap();
        }
    });
    let dir = store.session_dir(session);
    for (name, expected) in [("note", b"other"), ("occupied", b"later")] {
        let upload = store
            .stage(session, name.into(), b"first".to_vec())
            .await
            .unwrap();
        let request =
            TurnInput::text("note").with_attachments([AttachmentRequest::new(&upload.path)]);
        let error = store.resolve(session, request).await.unwrap_err();
        assert_eq!(
            std::fs::read(upload.path.with_extension("saved")).unwrap(),
            b"first"
        );
        assert_eq!(std::fs::read(&upload.path).unwrap(), expected);
        assert!(!dir.join(name).exists());
        assert_eq!(error.code, ErrorCode::Conflict);
    }
    let retained: Vec<_> = std::fs::read_dir(dir.join(".operations"))
        .unwrap()
        .map(|entry| std::fs::read(entry.unwrap().path()).unwrap())
        .collect();
    assert_eq!(retained, [b"other"]);
}

#[cfg(windows)]
#[tokio::test]
async fn promotion_uses_the_selected_entry() {
    let (root, id) = (TempDir::new().unwrap(), SessionId::new());
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    store.set_claim_hook(|p, iso| {
        if !iso {
            std::fs::rename(p, p.with_extension("saved")).unwrap();
            write_private(p, b"other");
        }
    });
    let up = store.stage(id, "note".into(), b"first".into());
    let up = up.await.unwrap().path;
    let req = TurnInput::text("note").with_attachments([AttachmentRequest::new(&up)]);
    let err = store.resolve(id, req).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert_eq!(std::fs::read(up.with_extension("saved")).unwrap(), b"first");
    assert_eq!(std::fs::read(&up).unwrap(), b"other");
    let dir = store.session_dir(id);
    assert!(!dir.join("note").exists());
    for e in std::fs::read_dir(dir.join(".operations")).unwrap() {
        let p = e.unwrap().path();
        let (ext, name) = (p.extension(), p.file_name().unwrap().to_string_lossy());
        assert!(ext.is_some_and(|x| x.eq_ignore_ascii_case("json")));
        assert!(name.starts_with(".fleet-op-"));
    }
}

#[tokio::test]
async fn promotion_preserves_occupied_entries() {
    let root = TempDir::new().unwrap();
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    let session = SessionId::new();
    let upload = store
        .stage(session, "note".into(), b"first".to_vec())
        .await
        .unwrap();
    let dir = store.session_dir(session);
    std::fs::write(dir.join("note"), b"existing").unwrap();
    let request = TurnInput::text("note").with_attachments([AttachmentRequest::new(&upload.path)]);
    let (input, undo) = store.resolve(session, request).await.unwrap().into_parts();
    let sent = input.content.last().unwrap().as_attachment().unwrap().0;
    std::fs::write(&upload.path, b"later").unwrap();
    let result = store.undo(undo).await;
    assert_eq!(std::fs::read(dir.join("note")).unwrap(), b"existing");
    assert_eq!(std::fs::read(sent.as_ref()).unwrap(), b"first");
    assert_eq!(std::fs::read(&upload.path).unwrap(), b"later");
    assert_eq!(result.unwrap_err().code, ErrorCode::Conflict);
}

#[tokio::test]
async fn promotion_needs_a_private_workspace() {
    let root = TempDir::new().unwrap();
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    let session = SessionId::new();
    let upload = store
        .stage(session, "note".into(), b"first".to_vec())
        .await
        .unwrap();
    std::fs::write(store.session_dir(session).join(".operations"), b"occupied").unwrap();
    let request = TurnInput::text("note").with_attachments([AttachmentRequest::new(&upload.path)]);
    store.resolve(session, request).await.unwrap_err();
    assert_eq!(std::fs::read(&upload.path).unwrap(), b"first");
}

#[tokio::test]
#[cfg(target_os = "macos")]
async fn promotion_contract_directory_access() {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    let rig = rig().await;
    let id = rig.create(None).await.id;
    let staged = rig.stage(id, "note", b"original".to_vec()).await.unwrap();
    let directory = rig.dir(id).join(".operations");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&directory)
        .unwrap();
    assert!(
        Command::new("chmod")
            .args(["+a", "everyone allow readattr"])
            .arg(&directory)
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(
        directory.metadata().unwrap().permissions().mode() & 0o077,
        0
    );
    let result = rig
        .send(id, "note", [AttachmentRequest::new(&staged.path)])
        .await;
    assert!(result.is_err());
    assert_eq!(std::fs::read(staged.path).unwrap(), b"original");
}

#[tokio::test]
async fn promotion_contract_batch_refusal() {
    let rig = rig().await;
    let id = rig.create(None).await.id;
    let source = rig.file("sample", b"original");
    let dir = rig.dir(id);
    #[cfg(not(windows))]
    std::fs::create_dir_all(&dir).unwrap();
    #[cfg(windows)]
    std::fs::remove_file(rig.stage(id, "init", vec![0]).await.unwrap().path).unwrap();
    write_private(&dir.join(".operations"), b"occupied");
    let result = rig
        .send(
            id,
            "note",
            [
                AttachmentRequest::new(&source),
                AttachmentRequest::new(source.with_extension("absent")),
            ],
        )
        .await;
    assert!(result.is_err());
    assert!(!dir.join("sample").exists());
    assert_eq!(std::fs::read(source).unwrap(), b"original");
}

#[tokio::test]
async fn promotion_contract_name_capacity() {
    let rig = rig().await;
    let id = rig.create(None).await.id;
    let staged = rig.stage(id, "note", b"original".to_vec()).await.unwrap();
    let directory = rig.dir(id);
    std::fs::write(directory.join("note"), []).unwrap();
    for suffix in 2..=999 {
        std::fs::write(directory.join(format!("note-{suffix}")), []).unwrap();
    }
    let error = rig
        .send(id, "note", [AttachmentRequest::new(&staged.path)])
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(std::fs::read(staged.path).unwrap(), b"original");
}

#[tokio::test]
async fn promotion_undo_uses_the_prepared_entries() {
    let root = TempDir::new().unwrap();
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    let session = SessionId::new();
    let upload = store
        .stage(session, "note".into(), b"first".to_vec())
        .await
        .unwrap();
    let external = TempDir::new().unwrap();
    let copy = external.path().join("copy");
    std::fs::write(&copy, b"first").unwrap();
    let input = TurnInput::text("note").with_attachments([
        AttachmentRequest::new(copy),
        AttachmentRequest::new(&upload.path),
    ]);
    let (_, undo) = store.resolve(session, input).await.unwrap().into_parts();
    let dir = store.session_dir(session);
    for leaf in ["copy", "note"] {
        let path = dir.join(leaf);
        std::fs::rename(&path, path.with_extension("saved")).unwrap();
        write_private(&path, b"other");
    }
    let result = store.undo(undo).await;
    for leaf in ["copy", "note"] {
        assert_eq!(std::fs::read(dir.join(leaf)).unwrap(), b"other");
    }
    assert!(!upload.path.exists());
    assert_eq!(result.unwrap_err().code, ErrorCode::Conflict);
}

#[tokio::test]
async fn promotion_follows_turn_delivery() {
    let rig = rig().await;
    for (agent, keep, parked) in [
        ("fake:busy_implement=2", false, false),
        ("fake:ambiguous_implement=2", true, false),
        ("fake:busy_implement=2", false, true),
        ("fake:ambiguous_implement=2", true, true),
    ] {
        let session = rig.create(Some(agent)).await;
        if parked {
            rig.kernel.sessions.park(session.id).await.unwrap();
        }
        let upload = rig
            .stage(session.id, "note", b"first".to_vec())
            .await
            .unwrap();
        rig.send(
            session.id,
            fleet_core::plan::IMPLEMENT_PROMPT,
            [AttachmentRequest::new(&upload.path)],
        )
        .await
        .unwrap_err();
        assert_eq!(rig.dir(session.id).join("note").is_file(), keep);
        assert_eq!(upload.path.is_file(), !keep);
    }
}

#[tokio::test]
async fn uploads_are_staged_then_moved_when_sent() {
    let r = rig().await;
    let s = r.create(None).await;
    let staged = r
        .stage(s.id, "Screenshot 2026-11-04 at 10.00.00.png", PNG.to_vec())
        .await
        .expect("staged");
    assert_eq!(staged.attachment.kind, AttachmentKind::Image);
    assert_eq!(
        staged.attachment.name,
        "Screenshot 2026-11-04 at 10.00.00.png"
    );
    assert!(
        staged
            .path
            .to_string_lossy()
            .ends_with("_screenshot-2026-11-04-at-10-00-00.png")
    );
    assert_eq!(r.staged(s.id), 1);

    r.send(
        s.id,
        "",
        [AttachmentRequest::new(&staged.path).named(staged.attachment.name.as_str())],
    )
    .await
    .expect("sent");
    r.wait_idle(s.id).await;
    assert_eq!(r.staged(s.id), 0);
    assert_eq!(r.stored(s.id), ["screenshot-2026-11-04-at-10-00-00.png"]);
    let users = r.user_items(s.id).await;
    let (_, meta) = users[0]
        .iter()
        .find_map(ContentBlock::as_attachment)
        .unwrap();
    assert_eq!(meta.name, "Screenshot 2026-11-04 at 10.00.00.png");

    // Limits: empty, too large, too many waiting.
    let err = r.stage(s.id, "a.png", Vec::new()).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    let err = r
        .stage(s.id, "a.png", vec![0; MAX_STAGED_BYTES + 1])
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidRequest);
    for n in 0..MAX_STAGED_PER_SESSION {
        r.stage(s.id, &format!("{n}.png"), PNG.to_vec())
            .await
            .expect("staged");
    }
    let err = r
        .stage(s.id, "one-more.png", PNG.to_vec())
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    // An unknown session cannot stage.
    let err = r
        .stage(SessionId::new(), "a.png", PNG.to_vec())
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
}

#[tokio::test]
async fn direct_send_keeps_its_staged_upload_until_delivery() {
    use std::sync::{Mutex, OnceLock, mpsc};
    use tokio::sync::Notify;

    static CLAIM: Notify = Notify::const_new();
    static RELEASE: OnceLock<Mutex<mpsc::Receiver<()>>> = OnceLock::new();
    let (release, wait) = mpsc::channel();
    assert!(RELEASE.set(Mutex::new(wait)).is_ok());
    let r = rig().await;
    let session = r.create(None).await.id;
    let upload = r.stage(session, "direct-send.txt", vec![1]).await.unwrap();
    r.kernel.attachments.set_claim_hook(|path, isolated| {
        let upload = path.parent().is_some_and(|dir| dir.ends_with("staged"));
        if !isolated && upload {
            CLAIM.notify_one();
            let wait = RELEASE.get().unwrap().lock().unwrap();
            wait.recv_timeout(WAIT).unwrap();
        }
    });
    let send = r.send(session, "note", [AttachmentRequest::new(upload.path)]);
    let discard = async {
        CLAIM.notified().await;
        // Also not when the session is gone, or its worktree.
        let removed = r.kernel.attachments.sweep_for_test(None, |_| false);
        assert_eq!(removed.await, 0, "the folder went during a send");
        let result = r.discard(session).await;
        release.send(()).unwrap();
        result
    };
    let (sent, discarded) = tokio::time::timeout(WAIT, async { tokio::join!(send, discard) })
        .await
        .expect("send and discard finish");
    let conflict = discarded.expect_err("discard refuses during send");
    assert_eq!(conflict.code, ErrorCode::Conflict);
    sent.expect("attachment send succeeds");
    r.wait_idle(session).await;
    let items = r.user_items(session).await;
    let (path, _) = items[0]
        .iter()
        .find_map(ContentBlock::as_attachment)
        .unwrap();
    assert_eq!(std::fs::read(path.as_ref()).unwrap(), [1]);
}

fn open_session_lock(dir: &Path) -> std::fs::File {
    #[cfg(unix)]
    return std::fs::File::open(dir).unwrap();
    #[cfg(windows)]
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join(".staged.lock"))
        .unwrap()
}

#[tokio::test]
async fn stage_and_discard_respect_the_session_lock() {
    let r = rig().await;
    let session = r.create(None).await.id;
    r.stage(session, "note", vec![1]).await.unwrap();
    let folder = open_session_lock(&r.dir(session));
    folder.try_lock().unwrap();
    let stage = r.stage(session, "other", vec![2]).await.unwrap_err();
    folder.unlock().unwrap();
    assert_eq!(stage.code, ErrorCode::Conflict);
    assert_eq!(stage.message, "staged uploads are in use");

    folder.try_lock_shared().unwrap();
    assert_eq!(
        r.discard(session).await.unwrap_err().code,
        ErrorCode::Conflict
    );
}

#[tokio::test]
async fn discard_refuses_during_a_steer_and_the_upload_rolls_back() {
    let r = rig().await;
    let session = r.create(None).await.id;
    let upload = r.stage(session, "note", vec![1]).await.unwrap();
    let ctx = RequestCtx::internal();
    r.kernel.test_gate_next_steer();
    let steer = r.kernel.handle(
        &ctx,
        RequestBody::Steer {
            session,
            input: TurnInput::text("note").with_attachments([AttachmentRequest::new(&upload.path)]),
            source_label: None,
        },
    );
    let discard = async {
        r.kernel.test_wait_steer_authorized().await;
        assert_eq!(std::fs::read(r.dir(session).join("note")).unwrap(), [1]);
        let result = r
            .kernel
            .handle(&ctx, RequestBody::DiscardStagedUploads { session })
            .await;
        r.kernel.test_release_steer_authorized();
        result
    };
    let (steered, discarded) = tokio::time::timeout(WAIT, async { tokio::join!(steer, discard) })
        .await
        .expect("steer and discard finish");
    let conflict = discarded.expect_err("discard must refuse during steer");
    assert_eq!(conflict.code, ErrorCode::Conflict);
    assert_eq!(conflict.message, "staged uploads are in use");
    assert!(steered.unwrap_err().not_sent);
    assert_eq!(std::fs::read(upload.path).unwrap(), [1]);
    assert_eq!(r.stored(session), Vec::<String>::new());
}

#[tokio::test]
async fn a_refused_turn_undoes_its_copies_and_keeps_its_uploads() {
    let r = rig().await;
    let s = r.create(Some(BUSY)).await;
    r.send(s.id, "go", []).await.expect("first turn");
    let staged = r.stage(s.id, "shot.png", PNG.to_vec()).await.unwrap();
    let file = r.file("a.txt", b"a");
    let refused = r
        .send(
            s.id,
            "while busy",
            [
                AttachmentRequest::new(&file),
                AttachmentRequest::new(&staged.path),
            ],
        )
        .await
        .expect_err("busy");
    assert_eq!(refused.code, ErrorCode::Conflict);
    assert!(r.stored(s.id).is_empty(), "{:?}", r.stored(s.id));
    assert_eq!(r.staged(s.id), 1, "the upload is back in staged/");
    assert!(staged.path.exists());
}

fn mark_old(path: &Path) {
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(std::time::SystemTime::UNIX_EPOCH)
        .unwrap();
}

async fn staged_file(
    store: &fleet_daemon::attachments::Attachments,
    id: SessionId,
    name: &str,
    byte: u8,
) -> PathBuf {
    store.stage(id, name.into(), vec![byte]).await.unwrap().path
}

fn write_private(path: &Path, bytes: &[u8]) {
    #[cfg(unix)]
    std::fs::write(path, bytes).unwrap();
    #[cfg(windows)]
    std::io::Write::write_all(
        &mut fleet_core::win_ipc_acl::create_private_file_new(path).unwrap(),
        bytes,
    )
    .unwrap();
}

// Tests Unix renameat rollback of a replaced claim; Windows verifies before move.
#[cfg(unix)]
#[tokio::test]
async fn cleanup_keeps_the_later_entry() {
    let root = TempDir::new().unwrap();
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    let id = SessionId::new();
    let note = store.stage(id, "note".into(), vec![1]).await.unwrap().path;
    mark_old(&note);
    store.set_claim_hook(|path, checked| {
        if checked && path.is_file() {
            std::fs::rename(path, path.with_file_name("prior")).unwrap();
            std::fs::write(path, [2]).unwrap();
        }
    });
    store.sweep_for_test(None, |_| true).await;
    assert_eq!(
        std::fs::read(store.session_dir(id).parent().unwrap().join("prior")).unwrap(),
        [1]
    );
    assert_eq!(std::fs::read(note).unwrap(), [2]);
}

#[cfg(windows)]
#[tokio::test]
async fn cleanup_keeps_the_later_entry() {
    fn swap_on(p: &Path, c: bool, want: bool) {
        if c == want && p.is_file() {
            std::fs::rename(p, p.with_file_name("prior")).unwrap();
            write_private(p, &[2]);
        }
    }
    let hooks: [fn(&Path, bool); 2] = [|p, c| swap_on(p, c, false), |p, c| swap_on(p, c, true)];
    for hook in hooks {
        let (root, id) = (TempDir::new().unwrap(), SessionId::new());
        let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
        let note = staged_file(&store, id, "note", 1).await;
        mark_old(&note);
        store.set_claim_hook(hook);
        store.sweep_for_test(None, |_| true).await;
        let att = store.session_dir(id).parent().unwrap().to_owned();
        assert_eq!(std::fs::read(att.join("prior")).unwrap(), [1]);
        let mut claims = Vec::new();
        for e in std::fs::read_dir(&att).unwrap() {
            let e = e.unwrap();
            if e.file_name().to_string_lossy().starts_with(".claim-") {
                claims.push(std::fs::read(e.path()).unwrap());
            }
        }
        assert_eq!(claims, [vec![2]]);
        assert!(!note.exists());
    }
}

#[tokio::test]
async fn cleanup_keeps_other_names() {
    let root = TempDir::new().unwrap();
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    for route in ["expiry", "orphan"] {
        let id = SessionId::new();
        let label = format!(
            "{}-abc",
            "a".repeat(fleet_core::attachment::MAX_NAME_BYTES - 5)
        );
        let file = staged_file(&store, id, &label, 1).await;
        // A name from before uploads got a unique part.
        let numbered = file.with_file_name(label.replace("abc", "-2"));
        write_private(&numbered, &[1]);
        let dir = store.session_dir(id);
        let kept = [file.with_file_name("other name"), dir.join("other name")];
        for path in &kept {
            write_private(path, &[2]);
        }
        // A stored name that cannot be opened as a file.
        std::fs::create_dir(file.with_file_name("blocked")).unwrap();
        let sent = dir.join("note");
        write_private(&sent, &[3]);
        for path in [&file, &numbered, &kept[0]] {
            mark_old(path);
        }
        store.sweep_for_test(None, move |_| route == "expiry").await;
        for path in kept {
            assert_eq!(std::fs::read(path).unwrap(), [2]);
        }
        assert!(!file.exists() && !numbered.exists());
        assert_eq!(sent.exists(), route != "orphan");
    }
}

#[tokio::test]
async fn cleanup_keeps_the_redirected_session() {
    let root = TempDir::new().unwrap();
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    let outside = TempDir::new().unwrap();
    let id = SessionId::new();
    let note = staged_file(&store, id, "note", 1).await;
    let session = store.session_dir(id);
    let saved = session.with_file_name("previous");
    std::fs::rename(&session, &saved).unwrap();
    let staged = outside.path().join("staged");
    std::fs::create_dir(&staged).unwrap();
    std::fs::write(staged.join("note"), [2]).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(outside.path(), &session).unwrap();
    #[cfg(windows)]
    fleet_core::win_fs::create_ntfs_junction(&session, outside.path()).unwrap();
    store.sweep_for_test(None, |_| false).await;
    let note = saved.join("staged").join(note.file_name().unwrap());
    assert_eq!(std::fs::read(note).unwrap(), [1]);
    assert_eq!(std::fs::read(staged.join("note")).unwrap(), [2]);
}

#[tokio::test]
async fn cleanup_contract_expiry() {
    let root = TempDir::new().unwrap();
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    let regular = SessionId::new();
    let changed = SessionId::new();
    let old = staged_file(&store, regular, "old", 1).await;
    let fresh = staged_file(&store, regular, "new", 2).await;
    let selected = staged_file(&store, changed, "old", 3).await;
    let replacement = store.session_dir(changed).join("other");
    std::fs::create_dir(&replacement).unwrap();
    let leaf = selected.file_name().unwrap();
    std::fs::write(replacement.join(leaf), [4]).unwrap();
    for path in [&old, &selected, &replacement.join(leaf)] {
        mark_old(path);
    }
    let staged = selected.parent().unwrap().to_owned();
    store
        .sweep_for_test(None, move |id| {
            if id == changed {
                std::fs::rename(&staged, staged.with_file_name("previous")).unwrap();
                std::fs::rename(&replacement, &staged).unwrap();
            }
            true
        })
        .await;
    assert!(!old.exists());
    assert_eq!(std::fs::read(fresh).unwrap(), [2]);
    assert_eq!(std::fs::read(&selected).unwrap(), [4]);
    let previous = store.session_dir(changed).join("previous");
    assert_eq!(std::fs::read(previous.join(leaf)).unwrap(), [3]);
}

// Tests Unix directory flock held across removal; Windows .staged.lock contention is tested in unit tests.
#[cfg(unix)]
#[tokio::test]
async fn a_folder_that_goes_takes_no_send() {
    static LOCKED: AtomicBool = AtomicBool::new(false);
    let root = TempDir::new().unwrap();
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    let note = staged_file(&store, SessionId::new(), "note", 1).await;
    store.set_claim_hook(|path, isolated| {
        if !isolated && path.join("staged").exists() {
            let send = std::fs::File::open(path).unwrap().try_lock_shared();
            LOCKED.store(send.is_err(), Ordering::Relaxed);
        }
    });
    assert_eq!(store.sweep_for_test(None, |_| false).await, 1);
    assert!(!note.exists() && LOCKED.load(Ordering::Relaxed));
}

// Tests Unix mid-gone swap; Windows twin swaps at claim after child handles close.
#[cfg(unix)]
#[tokio::test]
async fn cleanup_contract_session_snapshot() {
    check_cleanup_snapshot(false).await;
}

// Tests Unix mid-gone swap; Windows twin swaps at claim after child handles close.
#[cfg(unix)]
#[tokio::test]
async fn cleanup_contract_root_snapshot() {
    check_cleanup_snapshot(true).await;
}

#[cfg(windows)]
#[tokio::test]
async fn cleanup_contract_session_snapshot() {
    check_cleanup_snapshot(false).await;
}

#[cfg(windows)]
#[tokio::test]
async fn cleanup_contract_root_snapshot() {
    check_cleanup_snapshot(true).await;
}

#[cfg(windows)]
async fn check_cleanup_snapshot(r: bool) {
    fn swap(p: &Path, iso: bool, root: bool) {
        if !iso && p.is_dir() {
            let tgt = if root { p.parent().unwrap() } else { p };
            let stg = p.join("staged");
            let leaf = std::fs::read_dir(&stg).unwrap().next().unwrap().unwrap();
            std::fs::rename(tgt, tgt.with_file_name("previous")).unwrap();
            fleet_core::win_ipc_acl::create_missing_private_dirs(&stg).unwrap();
            write_private(&stg.join(leaf.file_name()), &[3]);
        }
    }
    let (root, held, id) = (TempDir::new().unwrap(), SessionId::new(), SessionId::new());
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    let mut wait = staged_file(&store, held, "open", 1).await;
    let note = staged_file(&store, id, "note", 2).await;
    let mut obs = store.session_dir(id).canonicalize().unwrap();
    if r {
        assert!(obs.pop());
    }
    let saved = obs.with_file_name("previous");
    let orig = saved.join(note.strip_prefix(&obs).unwrap());
    if r {
        wait = saved.join(wait.strip_prefix(&obs).unwrap());
    }
    let hooks: [fn(&Path, bool); 2] = [|p, i| swap(p, i, false), |p, i| swap(p, i, true)];
    store.set_claim_hook(hooks[usize::from(r)]);
    let keep = move |cand| {
        assert_eq!(cand, id);
        assert!(std::fs::rename(&obs, &saved).is_err());
        false
    };
    assert_eq!(store.sweep_for_test(Some(held), keep).await, 0);
    assert_eq!(std::fs::read(&note).unwrap(), [3]);
    assert_eq!(std::fs::read(orig).unwrap(), [2]);
    assert_eq!(std::fs::read(wait).unwrap(), [1]);
    if !r {
        store.set_claim_hook(|_, _| {});
        assert_eq!(store.sweep_for_test(Some(held), |_| false).await, 1);
        assert!(!note.exists());
    }
}

#[cfg(unix)]
async fn check_cleanup_snapshot(replace_root: bool) {
    let root = TempDir::new().unwrap();
    let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.path()));
    let held = SessionId::new();
    let id = SessionId::new();
    let waiting = staged_file(&store, held, "open", 1).await;
    let note = store.stage(id, "note".into(), vec![2]).await.unwrap().path;
    let session = store.session_dir(id).canonicalize().unwrap();
    let observed = if replace_root {
        session.parent().unwrap().to_owned()
    } else {
        session
    };
    let saved = observed.with_file_name("previous");
    let original = saved.join(note.strip_prefix(&observed).unwrap());
    let waiting = if replace_root {
        saved.join(waiting.strip_prefix(&observed).unwrap())
    } else {
        waiting
    };
    let replacement = note.clone();
    let count = store
        .sweep_for_test(Some(held), move |candidate| {
            assert_eq!(candidate, id);
            std::fs::rename(&observed, &saved).unwrap();
            std::fs::create_dir_all(replacement.parent().unwrap()).unwrap();
            std::fs::write(&replacement, [3]).unwrap();
            false
        })
        .await;
    assert_eq!(count, 0);
    assert_eq!(std::fs::read(&note).unwrap(), [3]);
    assert_eq!(std::fs::read(original).unwrap(), [2]);
    assert_eq!(std::fs::read(waiting).unwrap(), [1]);
    if !replace_root {
        assert_eq!(store.sweep_for_test(Some(held), |_| false).await, 1);
        assert!(!note.exists());
    }
}

#[tokio::test]
async fn uploads_expire_without_restart() {
    let rig = rig().await;
    let id = rig.create(None).await.id;
    let fresh = rig.stage(id, "fresh", vec![1]).await.unwrap();
    tokio::time::pause();
    for name in ["first", "second"] {
        let old = rig.stage(id, name, vec![2]).await.unwrap();
        let folder = open_session_lock(&rig.dir(id));
        mark_old(&old.path);
        tokio::time::advance(Duration::from_secs(3_601)).await;
        let deadline = Instant::now() + WAIT;
        while old.path.exists() || folder.try_lock_shared().is_err() {
            assert!(Instant::now() < deadline, "{name} did not expire");
            tokio::task::yield_now().await;
        }
        assert_eq!(std::fs::read(&fresh.path).unwrap(), [1]);
    }
}

#[tokio::test]
async fn stopping_keeps_uploads_for_resume() {
    let r = rig().await;
    let s = r.create(None).await;
    let file = r.file("keep.txt", b"keep");
    r.send(s.id, "x", [AttachmentRequest::new(&file)])
        .await
        .unwrap();
    r.wait_idle(s.id).await;
    r.stage(s.id, "never-sent.png", PNG.to_vec()).await.unwrap();
    let other = r.create(None).await;
    let untouched = r.stage(other.id, "keep.png", PNG.to_vec()).await.unwrap();
    let discard = RequestBody::DiscardStagedUploads { session: s.id };
    assert_eq!(
        r.kernel
            .handle(&RequestCtx::internal(), discard)
            .await
            .unwrap(),
        ResponseBody::Ok
    );
    assert_eq!(r.staged(s.id), 0);
    assert_eq!(r.stored(s.id), ["keep.txt"]);
    assert_eq!(std::fs::read(untouched.path).unwrap(), PNG);
    let upload = r.stage(s.id, "later.png", PNG.to_vec()).await.unwrap();
    r.kernel
        .handle(
            &RequestCtx::internal(),
            RequestBody::StopSession {
                id: s.id,
                scope: StopScope::Session,
            },
        )
        .await
        .expect("stopped");
    let ctx = RequestCtx::internal();
    let resume = r.kernel.sessions.resume(&ctx, s.id, StopScope::Session);
    resume.await.unwrap();
    let files = [AttachmentRequest::new(upload.path)];
    r.send(s.id, "", files).await.unwrap();
    assert_eq!(r.staged(s.id), 0);
    assert_eq!(r.stored(s.id), ["keep.txt", "later.png"]);
}

fn git(dir: &Path, args: &[&str]) {
    let out = crate::git_cmd()
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn source_policy_applies_to_stored_files() {
    const CASE: &str = "FLEET_TEST_SOURCE_LAYOUT";
    if let Some(root) = std::env::var_os(CASE) {
        let root = PathBuf::from(root);
        let session: SessionId = std::env::var("FLEET_TEST_SOURCE_OWNER")
            .unwrap()
            .parse()
            .unwrap();
        let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.join("fleet")));
        let dir = store.session_dir(session);
        let resolve = |path| {
            store.resolve(
                session,
                TurnInput::text("note").with_attachments(vec![AttachmentRequest::new(path)]),
            )
        };
        let expected = resolve(root.join("external")).await.unwrap_err();
        assert_eq!(expected.code, ErrorCode::InvalidRequest);
        for parent in [&dir, &dir.join("staged")] {
            let error = resolve(parent.join("sample")).await.unwrap_err();
            assert_eq!(
                (error.code, &error.message),
                (expected.code, &expected.message)
            );
            let _accepted = resolve(parent.join("ordinary")).await.unwrap();
        }
        return;
    }
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let session = SessionId::new();
    let dir = root
        .join("fleet")
        .join("attachments")
        .join(session.to_string());
    let staged = dir.join("staged");
    #[cfg(unix)]
    std::fs::create_dir_all(&staged).unwrap();
    #[cfg(windows)]
    {
        std::fs::create_dir_all(root.join("fleet")).unwrap();
        let store = fleet_daemon::attachments::Attachments::new(&Paths::new(root.join("fleet")));
        let init = store.stage(session, "init".into(), vec![0]).await.unwrap();
        std::fs::remove_file(init.path).unwrap();
    }
    let locations = [
        root.join("external"),
        dir.join("sample"),
        staged.join("sample"),
    ];
    for path in locations
        .iter()
        .cloned()
        .chain([dir.join("ordinary"), staged.join("ordinary")])
    {
        write_private(&path, b"fixture");
    }
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    #[cfg(windows)]
    std::os::windows::process::CommandExt::creation_flags(&mut cmd, 0x0800_0000);
    assert!(
        cmd.args([
            "--exact",
            "attachments::source_policy_applies_to_stored_files"
        ])
        .env(CASE, &root)
        .env("FLEET_TEST_SOURCE_OWNER", session.to_string())
        .env("KUBECONFIG", std::env::join_paths(locations).unwrap())
        .status()
        .unwrap()
        .success()
    );
}

#[tokio::test]
async fn source_policy_precedes_attachment_details() {
    let rig = rig().await;
    let ctx = RequestCtx::internal();
    let repo = rig.files.path();
    let project = reference_project(&rig, &ctx).await;
    rig.kernel
        .worktrees
        .attach(&ctx, project.id, repo.into(), None)
        .await
        .unwrap();
    let cwd = TempDir::new().unwrap();
    let session = rig
        .kernel
        .sessions
        .create(&ctx, create_req(cwd.path(), None))
        .await
        .unwrap();
    std::fs::create_dir(repo.join("directory")).unwrap();
    std::fs::File::create(repo.join("large"))
        .unwrap()
        .set_len(MAX_FILE_BYTES + 1)
        .unwrap();
    let send = |name: &str| {
        rig.send(
            session.id,
            "note",
            [AttachmentRequest::new(repo.join(name))],
        )
    };
    let expected = send("note").await.unwrap_err();
    assert!(expected.message.contains("another worktree"));
    for name in ["missing/leaf", "directory", "large"] {
        let error = send(name).await.unwrap_err();
        assert_eq!(
            (error.code, &error.message),
            (expected.code, &expected.message)
        );
    }
    assert_eq!(rig.stored(session.id), Vec::<String>::new());
}

// Shares reference_recorder helper from the Unix-only handoff module.
#[cfg(unix)]
#[tokio::test]
async fn source_policy_applies_to_text_locations() {
    let (driver, frames) = super::handoff::reference_recorder(HarnessKind::Claude);
    let rig = rig_with_drivers(DriverRegistry::new().with(driver)).await;
    let ctx = RequestCtx::internal();
    let project = reference_project(&rig, &ctx).await;
    rig.kernel
        .worktrees
        .attach(&ctx, project.id, rig.files.path().into(), None)
        .await
        .unwrap();
    let mut request = create_req(rig.files.path(), None);
    request.harness = HarnessRef::new(HarnessKind::Claude);
    let session = rig.kernel.sessions.create(&ctx, request).await.unwrap();
    let send = |text: String| {
        rig.kernel
            .sessions
            .send_turn(&ctx, session.id, TurnInput::text(text))
    };
    let path = rig.home.join("sample");
    let prompt = format!("review @{}", path.display());
    let missing = send(prompt.clone()).await.unwrap_err();
    std::fs::write(path, b"fixture").unwrap();
    let present = send(prompt).await.unwrap_err();
    assert_eq!(present.code, ErrorCode::InvalidRequest);
    assert_eq!(
        (missing.code, missing.message),
        (present.code, present.message)
    );
    assert_eq!(frames(), Vec::<TurnInput>::new());
    let ordinary = "review @./sample";
    send(ordinary.into()).await.unwrap();
    assert_eq!(frames()[0].content, TurnInput::text(ordinary).content);
}

async fn reference_project(rig: &Rig, ctx: &RequestCtx) -> fleet_core::model::Project {
    let repo = rig.files.path();
    git(repo, &["init", "-q", "-b", "main"]);
    std::fs::write(repo.join("note"), b"synthetic").unwrap();
    git(repo, &["add", "note"]);
    git(repo, &["commit", "-q", "-m", "fixture"]);
    rig.kernel
        .projects
        .add(ctx, None, ProjectSource::Local { path: repo.into() }, None)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_cwd_session_can_reference_its_attached_checkout_only() {
    let rig = rig().await;
    let repo = rig.files.path();
    let ctx = RequestCtx::internal();
    let project = reference_project(&rig, &ctx).await;
    rig.kernel
        .worktrees
        .attach(&ctx, project.id, repo.into(), None)
        .await
        .unwrap();
    let other = tempfile::tempdir().unwrap();
    let other_checkout = other.path().join("checkout");
    git(
        repo,
        &[
            "worktree",
            "add",
            "--detach",
            other_checkout.to_str().unwrap(),
        ],
    );
    rig.kernel
        .worktrees
        .attach(&ctx, project.id, other_checkout.clone(), None)
        .await
        .unwrap();
    let child = repo.join("subdir");
    std::fs::create_dir(&child).unwrap();
    let reference = |checkout: &Path| {
        TurnInput::blocks(vec![ContentBlock::resource(format!(
            "file://{}/note",
            checkout.display()
        ))])
    };
    let mut req = create_req(&child, None);
    req.initial_prompt = Some(reference(repo));
    let session = rig
        .kernel
        .sessions
        .create(&ctx, req)
        .await
        .expect("own attached checkout");
    rig.wait_idle(session.id).await;
    let attach = |root: &Path| [AttachmentRequest::new(root.join("note"))];
    let error = rig
        .send(session.id, "note", attach(&other_checkout))
        .await
        .expect_err("another checkout is not an attachment source");
    assert!(error.message.contains("another worktree"), "{error:?}");
    assert_eq!(rig.stored(session.id), Vec::<String>::new());
    assert!(
        rig.kernel
            .sessions
            .send_turn(&ctx, session.id, reference(&other_checkout))
            .await
            .is_err()
    );
    rig.send(session.id, "note", attach(repo))
        .await
        .expect("own checkout attachment");
    assert_eq!(rig.stored(session.id), ["note"]);

    let inner = repo.join("inner");
    git(
        repo,
        &["worktree", "add", "--detach", inner.to_str().unwrap()],
    );
    rig.kernel
        .worktrees
        .attach(&ctx, project.id, inner.clone(), None)
        .await
        .unwrap();
    let mut req = create_req(&inner, None);
    req.initial_prompt = Some(reference(&inner));
    let nested = rig
        .kernel
        .sessions
        .create(&ctx, req)
        .await
        .expect("nearest attached checkout owns the file");
    rig.wait_idle(nested.id).await;
    assert!(
        rig.kernel
            .sessions
            .send_turn(&ctx, nested.id, reference(repo))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn references_are_scoped_to_the_receiving_checkout() {
    let r = rig().await;
    let repo = r.files.path();
    let ctx = RequestCtx::internal();
    let project = reference_project(&r, &ctx).await;
    let mut sessions = Vec::new();
    for _ in 0..2 {
        let entry = r
            .kernel
            .worktrees
            .create(&ctx, project.id, None, None, None)
            .await
            .unwrap();
        let mut req = create_req(repo, None);
        req.cwd = None;
        req.worktree = Some(entry.worktree.id);
        sessions.push(r.kernel.sessions.create(&ctx, req).await.unwrap());
    }
    let uri = url::Url::from_file_path(sessions[0].cwd.join("note")).unwrap();
    let block = ContentBlock::resource(uri.to_string());
    let input = TurnInput::blocks(vec![block.clone()]);
    assert!(
        r.kernel
            .sessions
            .send_turn(&ctx, sessions[1].id, input.clone())
            .await
            .is_err()
    );
    r.kernel
        .sessions
        .send_turn(&ctx, sessions[0].id, input)
        .await
        .unwrap();
    r.sent.set(1);
    r.wait_idle(sessions[0].id).await;
    assert!(
        r.user_items(sessions[0].id)
            .await
            .iter()
            .flatten()
            .any(|item| item == &block)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_relative_resource_must_not_reach_a_different_checkout_at_dispatch() {
    for (kind, locator) in [
        (HarnessKind::Codex, "file://Cargo.toml"),
        (HarnessKind::Acp, "Cargo.toml"),
    ] {
        let (driver, dispatches) = super::handoff::reference_recorder(kind);
        let rig = rig_with_drivers(DriverRegistry::new().with(driver)).await;
        let repo = rig.files.path();
        let ctx = RequestCtx::internal();
        let project = reference_project(&rig, &ctx).await;
        let receiver = rig
            .kernel
            .worktrees
            .create(&ctx, project.id, None, None, None)
            .await
            .unwrap()
            .worktree;
        let other = rig
            .kernel
            .worktrees
            .create(&ctx, project.id, None, None, None)
            .await
            .unwrap()
            .worktree;
        let mut req = create_req(repo, None);
        req.harness = HarnessRef::new(kind);
        req.cwd = None;
        req.worktree = Some(receiver.id);
        let session = rig.kernel.sessions.create(&ctx, req).await.unwrap();
        let source = session.cwd.join("note").canonicalize().unwrap();
        let relative = session.cwd.join("Cargo.toml");
        let foreign = other.path.join("note").canonicalize().unwrap();
        std::os::unix::fs::symlink(&foreign, &relative).unwrap();
        assert_eq!(relative.canonicalize().unwrap(), foreign);
        assert_ne!(source, foreign);
        let input = |uri: String| TurnInput::blocks(vec![ContentBlock::resource(uri)]);
        rig.kernel
            .sessions
            .send_turn(
                &ctx,
                session.id,
                input(format!("file://{}", source.display())),
            )
            .await
            .unwrap();
        rig.sent.set(1);
        rig.wait_idle(session.id).await;
        assert_eq!(dispatches().len(), 1);
        let result = rig
            .kernel
            .sessions
            .send_turn(&ctx, session.id, input(locator.into()))
            .await;
        assert_eq!(
            dispatches().len(),
            1,
            "{kind:?} received a locator for another checkout"
        );
        assert!(result.is_err_and(|error| error.code == ErrorCode::InvalidRequest));
        std::os::unix::fs::symlink(&source, session.cwd.join("local-alias")).unwrap();
        let locator = if kind == HarnessKind::Codex {
            "file://./local-alias"
        } else {
            "./local-alias"
        };
        rig.kernel
            .sessions
            .send_turn(&ctx, session.id, input(locator.into()))
            .await
            .expect("relative reference to the receiving checkout");
        let frames = dispatches();
        assert_eq!(frames.len(), 2);
        let [
            ContentBlock::Resource {
                uri,
                attachment: None,
            },
        ] = frames[1].content.as_slice()
        else {
            panic!("expected a single checked local resource");
        };
        assert_eq!(
            url::Url::parse(uri).unwrap().to_file_path().unwrap(),
            source
        );
    }
}

#[tokio::test]
async fn removing_the_worktree_removes_its_sessions_attachments() {
    let r = rig().await;
    let source = r.files.path().join("src");
    std::fs::create_dir_all(&source).unwrap();
    git(&source, &["init", "-q", "-b", "main"]);
    std::fs::write(source.join("README"), "hello\n").unwrap();
    git(&source, &["add", "."]);
    git(&source, &["commit", "-q", "-m", "initial"]);
    let ctx = RequestCtx::internal();
    let project = r
        .kernel
        .projects
        .add(&ctx, None, ProjectSource::Local { path: source }, None)
        .await
        .expect("add project");
    let worktree: WorktreeId = r
        .kernel
        .worktrees
        .create(&ctx, project.id, None, None, None)
        .await
        .expect("create worktree")
        .worktree
        .id;
    let mut req = create_req(Path::new("/"), None);
    req.cwd = None;
    req.worktree = Some(worktree);
    let in_tree = r.kernel.sessions.create(&ctx, req).await.unwrap();
    // A session elsewhere keeps its folder.
    let elsewhere = r.create(None).await;
    let file = r.file("spec.txt", b"spec");
    for s in [in_tree.id, elsewhere.id] {
        r.send(s, "x", [AttachmentRequest::new(&file)])
            .await
            .unwrap();
        r.wait_idle(s).await;
        assert_eq!(r.stored(s), ["spec.txt"]);
    }
    r.kernel
        .handle(
            &ctx,
            RequestBody::RemoveWorktree {
                id: worktree,
                force: true,
            },
        )
        .await
        .expect("removed");
    let start = Instant::now();
    while r.dir(in_tree.id).exists() {
        assert!(start.elapsed() < WAIT, "the folder outlived its worktree");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(r.stored(elsewhere.id), ["spec.txt"]);
}
