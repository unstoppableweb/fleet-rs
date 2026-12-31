#![allow(dead_code, reason = "shared secret helper")]
#![expect(clippy::unwrap_used, reason = "test helper")]
#[cfg(unix)]
pub(crate) fn write_private_file(p: &std::path::Path, d: impl AsRef<[u8]>) {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::write(p, d).unwrap();
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o600)).unwrap();
}
#[cfg(windows)]
pub(crate) fn write_private_file(p: &std::path::Path, d: impl AsRef<[u8]>) {
    use fleet_core::win_ipc_acl as a;
    a::ensure_private_dir(p.parent().unwrap()).unwrap();
    let _ = std::fs::remove_file(p);
    std::io::Write::write_all(&mut a::create_private_file_new(p).unwrap(), d.as_ref()).unwrap();
}
