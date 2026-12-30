//! Counts the programs of commands (macOS only). Reads only: no signal, no other
//! program, no argument, no environment.

/// A command with many programs: a Unix session whose leader is a direct child
/// of `parent`. A program that left its process group or lost its parent counts.
#[derive(Debug)]
pub struct LargeCommand {
    pub parent: u32,
    pub leader: (u32, crate::StartTime),
    pub programs: usize,
    /// The most frequent short program name.
    pub name: String,
}

/// The commands of `parents` with at least `least` programs, from one pass over
/// the process list. Blocking. Elsewhere than on macOS it finds none.
pub fn large_commands(parents: &[u32], least: usize) -> crate::Result<Vec<LargeCommand>> {
    #[cfg(target_os = "macos")]
    {
        use crate::identity::{parent_and_start_time, session_id, short_name};
        use std::collections::HashMap;

        let mut sessions = HashMap::<u32, Vec<u32>>::new();
        for pid in crate::holders::process_ids()? {
            if let Some(session) = session_id(pid) {
                sessions.entry(session).or_default().push(pid);
            }
        }
        sessions.retain(|_, pids| pids.len() >= least);
        let large = sessions.into_iter().filter_map(|(leader, pids)| {
            let (parent, start) = parent_and_start_time(leader)?;
            let mut names = HashMap::new();
            for name in pids.iter().filter_map(|pid| short_name(*pid)) {
                *names.entry(name).or_insert(0) += 1;
            }
            parents.contains(&parent).then_some(LargeCommand {
                parent,
                leader: (leader, start),
                programs: pids.len(),
                name: names.into_iter().max_by_key(|(_, count)| *count)?.0,
            })
        });
        Ok(large.collect())
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = (parents, least);
        Ok(Vec::new())
    }
}

/// The available memory of the computer in percent, without compressed and
/// wired memory. `None` if it cannot be read, and elsewhere than on macOS.
pub fn available_memory_percent() -> Option<u32> {
    #[cfg(target_os = "macos")]
    {
        let (mut percent, mut size) = (0_u32, size_of::<u32>());
        let (name, value) = (c"kern.memorystatus_level", (&raw mut percent).cast());
        // SAFETY: `name` ends with NUL, `value` is writable for `size` bytes,
        // nothing is set, and no pointer is kept after the call.
        let result = unsafe {
            libc::sysctlbyname(name.as_ptr(), value, &raw mut size, std::ptr::null_mut(), 0)
        };
        (result == 0).then_some(percent)
    }
    #[cfg(not(target_os = "macos"))]
    {
        None
    }
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use std::io::Read;
    use std::process::{Command, Stdio};

    use super::{available_memory_percent, large_commands};

    /// One of the six leaves the process group. All end when their input closes.
    #[test]
    fn a_command_counts_with_all_programs_of_its_unix_session() {
        let script = "import os, sys\nos.setsid()\nfor i in range(5):\n    if os.fork() == 0:\n        \
                      if i == 0:\n            os.setpgid(0, 0)\n        break\n\
                      os.write(1, b\"x\")\nsys.stdin.read()\n";
        let mut first = Command::new("python3")
            .args(["-I", "-c", script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        // Each program writes one byte when it is ready.
        let mut ready = [0; 6];
        first.stdout.take().unwrap().read_exact(&mut ready).unwrap();

        let me = std::process::id();
        let mine = |parents: &[u32], least| {
            let mut found = large_commands(parents, least).unwrap();
            found.retain(|command| command.leader.0 == first.id());
            found
        };
        let (found, more, other) = (mine(&[me], 6), mine(&[me], 7), mine(&[1], 6));
        drop(first.stdin.take());
        first.wait().unwrap();

        assert_eq!((found[0].parent, found[0].programs), (me, 6));
        assert!(found[0].name.starts_with(['P', 'p']), "{found:?}");
        assert_eq!((more.len(), other.len()), (0, 0), "size and parent");
        assert!(available_memory_percent().is_some_and(|percent| percent <= 100));
    }
}
