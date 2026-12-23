//! Compile-only fail-closed implementation outside supported Unix targets.
#![expect(
    clippy::unused_self,
    reason = "compile-only fail-closed stubs matching the Unix Namespace API"
)]
use super::{Boundary, Identity, LiveFiles, Registry};
use crate::error::{Result, StoreError};
use std::{
    ffi::OsStr,
    fs::File,
    path::{Path, PathBuf},
};
pub(super) const REMEDY: &str = "stop all owners and preserve both binding and namespace; use a compatible build on a supported Unix filesystem";
pub(super) fn error(
    path: &Path,
    operation: &'static str,
    reason: impl std::fmt::Display,
) -> StoreError {
    StoreError::Backup {
        path: path.to_owned(),
        operation,
        reason: reason.to_string(),
        remedy: REMEDY,
    }
}
fn unsupported<T>() -> Result<T> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "generation-aware backup ownership requires Unix",
    )
    .into())
}
pub(super) fn sync(_: &File) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "Unix generation ownership required",
    ))
}
pub(super) fn live_generation(_: &Path) -> std::io::Result<Option<uuid::Uuid>> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "Unix generation ownership required",
    ))
}
pub(super) type LiveId = Identity;

pub(super) fn path_live_id(_: &Path) -> std::io::Result<Option<LiveId>> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "Unix generation ownership required",
    ))
}

pub(super) fn live_id_matches(live: LiveId, identity: Identity) -> bool {
    live.device == identity.device && live.inode == identity.inode
}
#[derive(Debug)]
pub(super) struct Namespace {
    pub(super) path: PathBuf,
}
impl Namespace {
    pub(super) fn open(database: &Path, create: bool, _: &LiveFiles) -> Result<Option<Self>> {
        let mut root = database.as_os_str().to_owned();
        root.push(".fleet-backups.json");
        if !create && !PathBuf::from(root).try_exists()? {
            return Ok(None);
        }
        unsupported()
    }
    pub(super) fn recover_slots(&self, _: &Registry, _: &LiveFiles) -> Result<()> {
        unsupported()
    }
    pub(super) fn verify(&self, _: &LiveFiles) -> Result<()> {
        unsupported()
    }
    pub(super) fn read_registry(&self, _: &LiveFiles) -> Result<(Vec<u8>, Identity)> {
        unsupported()
    }
    pub(super) fn identity(&self, _: &OsStr, _: &LiveFiles) -> Result<Option<Identity>> {
        unsupported()
    }
    pub(super) fn write_registry(
        &self,
        _: &[u8],
        _: Option<Identity>,
        _: &LiveFiles,
    ) -> Result<Identity> {
        unsupported()
    }
    #[expect(
        dead_code,
        reason = "compile-only stub matching the Unix Namespace API"
    )]
    pub(super) fn create(&self, _: &str, _: &LiveFiles) -> Result<(File, Identity)> {
        unsupported()
    }
    #[expect(
        dead_code,
        reason = "compile-only stub matching the Unix Namespace API"
    )]
    pub(super) fn rename(&self, _: &str, _: &str, _: Identity, _: &LiveFiles) -> Result<()> {
        unsupported()
    }
    pub(super) fn unlink(&self, _: &OsStr, _: Identity, _: &LiveFiles) -> Result<bool> {
        unsupported()
    }
    pub(super) fn create_with_hook(
        &self,
        _: &str,
        _: &LiveFiles,
        _: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<(File, Identity)> {
        unsupported()
    }
    pub(super) fn rename_with_hook(
        &self,
        _: &str,
        _: &str,
        _: Identity,
        _: &LiveFiles,
        _: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<()> {
        unsupported()
    }
    pub(super) fn unlink_with_hook(
        &self,
        _: &OsStr,
        _: Identity,
        _: &LiveFiles,
        _: &mut impl FnMut(Boundary, &Path) -> Result<()>,
    ) -> Result<bool> {
        unsupported()
    }
}
