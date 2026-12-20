use std::borrow::Borrow;
use std::fs::File;

/// Owns an acquired file lock and explicitly unlocks it on drop.
///
/// On Unix, this releases the lock even if a forked child still holds a
/// descriptor for the same open file description. A panic that unwinds runs
/// this cleanup. `SIGKILL` or abort skips `Drop`, so an inherited descriptor
/// can keep the lock held until the child execs or exits.
///
/// Use a single guard for each locked open file description. Dropping any
/// guard for that description releases its lock.
#[must_use]
#[derive(Debug)]
pub struct FileLock<F: Borrow<File> = File>(F);

impl<F: Borrow<File>> FileLock<F> {
    /// Takes responsibility for releasing a lock already acquired on `file`.
    pub fn adopt(file: F) -> Self {
        Self(file)
    }
}

impl<F: Borrow<File>> Drop for FileLock<F> {
    fn drop(&mut self) {
        // Drop cannot report an unlock error. The owned handle is released next.
        let _ = self.0.borrow().unlock();
    }
}

#[cfg(all(test, unix))]
#[expect(clippy::unwrap_used, reason = "unit tests")]
mod tests {
    use super::FileLock;
    use std::fs::{File, TryLockError};
    use std::io::{Read as _, Write as _, pipe};
    use std::os::unix::process::CommandExt as _;
    use std::process::Command;
    use std::thread;

    #[test]
    fn left_over_lock_is_released_by_explicit_unlock() {
        // Closing the parent's descriptor alone leaves the child's lock held.
        assert!(matches!(
            probe_while_inherited(std::convert::identity),
            Err(TryLockError::WouldBlock)
        ));
        probe_while_inherited(FileLock::adopt).unwrap();
    }

    fn probe_while_inherited<T>(hold: impl FnOnce(File) -> T) -> Result<(), TryLockError> {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("lock");
        let file = File::create(&path).unwrap();
        file.try_lock().unwrap();
        let held = hold(file);

        let (mut ready_r, ready_w) = pipe().unwrap();
        let (go_r, mut go_w) = pipe().unwrap();
        // `spawn` waits for exec, so the parent probes on this thread.
        let spawn = thread::spawn(move || {
            let mut command = Command::new("true");
            #[expect(unsafe_code, reason = "park the child after fork and before exec")]
            // SAFETY: The child hook only retries async-signal-safe pipe I/O.
            unsafe {
                command.pre_exec(move || {
                    rustix::io::retry_on_intr(|| rustix::io::write(&ready_w, b"r"))?;
                    rustix::io::retry_on_intr(|| rustix::io::read(&go_r, &mut [0_u8; 1]))?;
                    Ok(())
                });
            }
            command.spawn()
        });

        ready_r.read_exact(&mut [0]).unwrap();
        drop(held);
        let attempt = File::options()
            .write(true)
            .open(path)
            .map(|probe| probe.try_lock());
        go_w.write_all(b"g").unwrap();
        assert!(spawn.join().unwrap().unwrap().wait().unwrap().success());
        attempt.unwrap()
    }
}
