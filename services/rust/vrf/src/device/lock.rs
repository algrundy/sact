use sact_runtime::ServiceError;
use std::{
    fs::{File, OpenOptions},
    path::Path,
};
/// Advisory OS lock, shared by all vrf processes using the same lock directory.
/// The inode is never unlinked: replacing it would allow overlapping owners.
pub struct DeviceLock {
    _file: File,
}
impl DeviceLock {
    #[cfg(unix)]
    pub(crate) fn descriptor(&self) -> std::os::fd::RawFd {
        use std::os::fd::AsRawFd;
        self._file.as_raw_fd()
    }
    pub fn acquire(dir: &Path, identity: &str) -> Result<Self, ServiceError> {
        std::fs::create_dir_all(dir).map_err(|_| ServiceError::backend_unavailable())?;
        let key = blake3::hash(identity.as_bytes()).to_hex();
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let file = options
            .open(dir.join(format!("{key}.lock")))
            .map_err(|_| ServiceError::backend_unavailable())?;
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            // SAFETY: a live owned descriptor, with no pointers passed across FFI.
            if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
                return Err(ServiceError::new(
                    409,
                    "device_busy",
                    true,
                    "receiver is already owned by another capture",
                ));
            }
            Ok(Self { _file: file })
        }
        #[cfg(not(unix))]
        {
            let _ = file;
            Err(ServiceError::not_implemented())
        }
    }
}
impl Drop for DeviceLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            // Explicit unlock avoids a concurrent fork temporarily retaining ownership
            // through an inherited descriptor. Supervisors drop only after child reap.
            unsafe {
                libc::flock(self._file.as_raw_fd(), libc::LOCK_UN);
            }
        }
    }
}
