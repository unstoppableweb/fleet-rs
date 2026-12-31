#![allow(dead_code, reason = "shared secret helper")]
#![expect(clippy::unwrap_used, reason = "test helper")]

pub(crate) fn write_private_file(path: &std::path::Path, data: impl AsRef<[u8]>) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::write(path, data).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    #[cfg(windows)]
    {
        use std::io::Write as _;
        fleet_core::win_ipc_acl::ensure_private_dir(path.parent().unwrap()).unwrap();
        let _ = std::fs::remove_file(path);
        let mut file = fleet_core::win_ipc_acl::create_private_file_new(path).unwrap();
        file.write_all(data.as_ref()).unwrap();
    }
}
