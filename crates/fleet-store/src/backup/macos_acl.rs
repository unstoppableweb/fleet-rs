//! Read-only ACL validation for pinned macOS backup namespace descriptors.
//!
//! Darwin ACL grants can exceed mode 0700/0600. Inspect the descriptor rather
//! than a path: `/dev/fd` ACL lookup does not inspect the referenced object's ACL.
#![expect(
    unsafe_code,
    reason = "isolated read-only Darwin ACL FFI; rustix has no fd-native ACL query"
)]

use std::ffi::{c_int, c_void};
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd as _;

// SAFETY: these declarations match the Darwin SDK's <sys/acl.h>. ACL values
// are opaque allocations returned by acl_get_fd_np and released by acl_free.
unsafe extern "C" {
    fn acl_get_fd_np(fd: c_int, acl_type: c_int) -> *mut c_void;
    fn acl_free(acl: *mut c_void) -> c_int;
}

/// Refuse any extended ACL, including deny-only ACLs, rather than interpret
/// principal membership or inheritance and accidentally widen the trust boundary.
pub(super) fn require_no_acl(file: &File) -> io::Result<()> {
    // ACL_TYPE_EXTENDED from Darwin <sys/acl.h>.
    const ACL_TYPE_EXTENDED: c_int = 0x100;
    // SAFETY: File keeps its descriptor valid for the call. The constant is
    // Darwin's extended ACL selector; the call neither closes nor mutates it.
    let acl = unsafe { acl_get_fd_np(file.as_raw_fd(), ACL_TYPE_EXTENDED) };
    if acl.is_null() {
        let error = io::Error::last_os_error();
        // Darwin acl_get_fd_np uses fstatx_np + filesec_get_property(FILESEC_ACL).
        // A valid fd with no FILESEC_ACL reports ENOENT. Every other native
        // failure is refused; unsupported filesystems are never assumed private.
        return if error.raw_os_error() == Some(rustix::io::Errno::NOENT.raw_os_error()) {
            Ok(())
        } else {
            Err(error)
        };
    }
    // SAFETY: acl is the non-null allocation returned immediately above, has
    // not escaped or been freed, and is freed exactly once before any return.
    if unsafe { acl_free(acl) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Err(io::Error::new(
        io::ErrorKind::PermissionDenied,
        "extended ACL present on private backup state; owner-only mode bits are insufficient",
    ))
}
