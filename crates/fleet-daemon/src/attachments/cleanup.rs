use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use fleet_core::SessionId;

use super::{STAGED, directory::Directory};

pub(super) struct Root {
    home: Directory,
    pub(super) dir: Directory,
}

impl Root {
    pub(super) fn open(home: &Path) -> io::Result<Self> {
        let home = Directory::home(home)?;
        let dir = home.existing("attachments".as_ref())?;
        Ok(Self { home, dir })
    }

    fn verify(&self) -> io::Result<()> {
        self.home.verify_child("attachments".as_ref(), &self.dir)
    }

    pub(super) fn folder(self: &Arc<Self>, id: SessionId) -> io::Result<Folder> {
        let name = id.to_string();
        let dir = self.dir.existing(name.as_ref())?;
        let staged = optional_directory(&dir, STAGED)?;
        Ok(Folder {
            root: Arc::clone(self),
            name,
            dir,
            staged,
        })
    }
}

pub(crate) struct Folder {
    root: Arc<Root>,
    name: String,
    pub(super) dir: Directory,
    staged: Option<Directory>,
}

impl Folder {
    fn verify(&self) -> io::Result<()> {
        self.root.verify()?;
        self.root.dir.verify_child(self.name.as_ref(), &self.dir)
    }

    pub(super) fn expire(&self, before: SystemTime) -> io::Result<()> {
        let Some(staged) = &self.staged else {
            return Ok(());
        };
        let bound = || {
            self.verify()?;
            self.dir.verify_child(STAGED.as_ref(), staged)
        };
        bound()?;
        self.files(
            staged,
            |file| Ok(file.metadata()?.modified()? < before),
            bound,
        )
    }

    pub(super) fn stop(&self) -> io::Result<()> {
        self.verify()?;
        self.clear_staged_dir(self.staged.as_ref(), || self.verify())
    }

    fn clear_staged_dir(
        &self,
        staged: Option<&Directory>,
        bound: impl Fn() -> io::Result<()>,
    ) -> io::Result<()> {
        let Some(staged) = staged else {
            return Ok(());
        };
        self.dir.verify_child(STAGED.as_ref(), staged)?;
        self.dir.claim_in(
            STAGED.as_ref(),
            &staged.fd,
            self.root.dir.clone(),
            |claim| {
                bound()?;
                self.files(staged, |_| Ok(true), &bound)?;
                bound()?;
                claim.dispose(&staged.fd)
            },
        )
    }

    pub(super) fn discard(self) -> io::Result<()> {
        self.verify()?;
        #[cfg(windows)]
        let Folder {
            root,
            name,
            dir,
            staged,
        } = self;
        #[cfg(windows)]
        let had_staged = staged.is_some();
        #[cfg(windows)]
        drop(staged);
        #[cfg(windows)]
        let this = Folder {
            root,
            name,
            dir,
            staged: None,
        };
        #[cfg(not(windows))]
        let this = self;
        this.root.dir.claim_in(
            this.name.as_ref(),
            &this.dir.fd,
            this.root.dir.clone(),
            |claim| {
                let bound = || this.root.verify();
                bound()?;
                #[cfg(windows)]
                {
                    let staged = if had_staged {
                        optional_directory(&this.dir, STAGED)?
                    } else {
                        None
                    };
                    let cleared = this
                        .clear_staged_dir(staged.as_ref(), bound)
                        .or_else(keep_nonempty);
                    // Drop any child directory handle before `claim.dispose` moves `this.dir`.
                    drop(staged);
                    cleared?;
                }
                #[cfg(not(windows))]
                this.clear_staged_dir(this.staged.as_ref(), bound)
                    .or_else(keep_nonempty)?;
                if let Some(operations) = optional_directory(&this.dir, ".operations")? {
                    this.dir.verify_child(".operations".as_ref(), &operations)?;
                    this.dir
                        .claim_in(
                            ".operations".as_ref(),
                            &operations.fd,
                            this.root.dir.clone(),
                            |empty| {
                                bound()?;
                                empty.dispose(&operations.fd)
                            },
                        )
                        .or_else(keep_nonempty)?;
                }
                this.files(&this.dir, |_| Ok(true), bound)?;
                bound()?;
                claim.dispose(&this.dir.fd)
            },
        )
    }

    fn files(
        &self,
        dir: &Directory,
        eligible: impl Fn(&File) -> io::Result<bool>,
        bound: impl Fn() -> io::Result<()>,
    ) -> io::Result<()> {
        for (name, ino) in dir.entries()? {
            if !name.to_str().is_some_and(stored_name) {
                continue;
            }
            let Ok(file) = dir.entry(&name) else { continue };
            if super::directory::file_ino(&file) != Some(ino) || !eligible(&file)? {
                continue;
            }
            bound()?;
            dir.claim_in(&name, &file, self.root.dir.clone(), |claim| {
                bound()?;
                if !eligible(&file)? {
                    return Err(io::Error::other("attachment changed"));
                }
                claim.dispose(&file)
            })?;
        }
        Ok(())
    }
}

fn keep_nonempty(error: io::Error) -> io::Result<()> {
    if error.kind() == io::ErrorKind::DirectoryNotEmpty {
        Ok(())
    } else {
        Err(error)
    }
}

fn stored_name(name: &str) -> bool {
    use fleet_core::attachment::disk_name;
    let (stem, ext) = name.rfind('.').map_or((name, ""), |at| name.split_at(at));
    let base_matches = |stem: &str| {
        let base = format!("{stem}{ext}");
        disk_name(&base) == base
            || (stem.ends_with('-') && disk_name(&format!("{stem}x{ext}")) == base)
    };
    base_matches(stem)
        || stem.rsplit_once('-').is_some_and(|(base, number)| {
            number.parse::<u32>().is_ok_and(|n| {
                (2..=super::MAX_SUFFIX).contains(&n)
                    && super::candidate(&format!("{base}{ext}"), n) == name
                    && base_matches(base)
            })
        })
}

fn optional_directory(dir: &Directory, name: &str) -> io::Result<Option<Directory>> {
    match dir.existing(name.as_ref()) {
        Ok(child) => Ok(Some(child)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn windows_discard_closes_staged_handle_before_disposing_folder() {
        let home = tempfile::tempdir().unwrap();
        Directory::prepare_root(home.path()).unwrap();

        let id = SessionId::new();
        let folder_path = home.path().join("attachments").join(id.to_string());
        let staged_path = folder_path.join(STAGED);
        std::fs::create_dir_all(&staged_path).unwrap();
        std::fs::write(staged_path.join("note.txt"), b"hello").unwrap();

        let root = Arc::new(Root::open(home.path()).unwrap());
        let folder = root.folder(id).unwrap();
        assert!(folder.staged.is_some());

        folder.discard().expect("discard closes staged handle");
        assert!(!folder_path.exists());
    }
}
