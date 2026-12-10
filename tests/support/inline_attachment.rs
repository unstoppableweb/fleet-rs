use std::fs;
use std::path::{Path, PathBuf};

use fleet_core::SessionId;
use fleet_core::attachment::{Attachment, AttachmentKind, paths::PreparedAttachment};
use fleet_core::event::{ContentBlock, TurnInput};

pub(super) const ENCODED: &str = "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==";
const IMAGE: &[u8] =
    b"GIF89a\x01\0\x01\0\x80\0\0\0\0\0\xff\xff\xff,\0\0\0\0\x01\0\x01\0\0\x02\x01L\0;";

pub(super) fn prepared(
    home: &Path,
    owner: SessionId,
    name: &str,
    swap: bool,
) -> (PathBuf, TurnInput) {
    let canon_home = home.canonicalize().unwrap();
    #[cfg(windows)]
    let canon_home = fleet_core::win_fs::strip_verbatim_prefix(&canon_home);
    let dir = canon_home.join("attachments").join(owner.to_string());
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    fs::write(&path, IMAGE).unwrap();
    let mut copy =
        PreparedAttachment::bind(home, owner, &path, fs::File::open(&path).unwrap()).unwrap();
    if swap {
        let mut alternate = IMAGE.to_vec();
        alternate[16] = 0;
        fs::write(path.with_extension("alternate"), alternate).unwrap();
        copy.set_before_read(|path| {
            fs::rename(path, path.with_extension("original"))?;
            fs::rename(path.with_extension("alternate"), path)
        });
    }
    let mut input = TurnInput::blocks(vec![ContentBlock::attached(
        path.to_str().unwrap(),
        Attachment {
            name: name.into(),
            kind: AttachmentKind::Image,
            mime: "image/gif".into(),
            size: IMAGE.len() as u64,
        },
    )]);
    input.meta.add_copy(copy);
    (path, input)
}
