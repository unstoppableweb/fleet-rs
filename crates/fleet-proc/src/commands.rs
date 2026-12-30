//! Counts the programs of commands (macOS only). Reads only: no signal, no other
//! program, no argument, no environment.

use std::collections::HashMap;

use crate::StartTime;

/// Harness processes by pid, with their start time and a note of the caller.
pub type Harnesses<T> = HashMap<u32, (StartTime, T)>;
/// Commands by Unix session ID.
pub type Commands<T> = HashMap<u32, AgentCommand<T>>;

/// A Unix session whose leader was seen as a direct child of a harness process.
/// It stays a command when the leader ends, until the session has no program.
/// Before that, the kernel gives its ID to no new process.
#[derive(Debug, Default)]
pub struct AgentCommand<T> {
    /// Start time of the leader.
    pub start: StartTime,
    pub programs: usize,
    /// The most frequent short program name, read only for a large command.
    pub name: String,
    /// The note of the harness process. The caller can change it.
    pub note: T,
}

/// Brings `commands` up to date with one pass over the process list. A failed
/// pass changes nothing. Blocking. Elsewhere than on macOS it finds none.
pub fn look<T: Clone>(
    harnesses: &Harnesses<T>,
    commands: &mut Commands<T>,
    large: usize,
) -> crate::Result<()> {
    #[cfg(target_os = "macos")]
    {
        use crate::identity::{parent_and_name, process_start_time, session_id};

        let mut sessions = HashMap::<u32, Vec<u32>>::new();
        for pid in crate::holders::process_ids()? {
            if let Some(session) = session_id(pid) {
                sessions.entry(session).or_default().push(pid);
            }
        }
        commands.retain(|id, command| {
            let same = |start| start == command.start;
            sessions.contains_key(id) && process_start_time(*id).is_none_or(same)
        });
        let new = |id: u32| {
            let (parent, _) = parent_and_name(id)?;
            let (start, note) = harnesses.get(&parent)?;
            (process_start_time(parent)? == *start).then_some(())?;
            Some(AgentCommand {
                start: process_start_time(id)?,
                programs: 0,
                name: String::new(),
                note: note.clone(),
            })
        };
        for (id, pids) in sessions {
            if !commands.contains_key(&id) {
                commands.extend(new(id).map(|command| (id, command)));
            }
            if let Some(command) = commands.get_mut(&id) {
                command.programs = pids.len();
                if pids.len() >= large {
                    let mut names = HashMap::new();
                    for (_, name) in pids.into_iter().filter_map(parent_and_name) {
                        *names.entry(name).or_insert(0) += 1;
                    }
                    let most = names.into_iter().max_by_key(|(_, count)| *count);
                    command.name = most.unwrap_or_default().0;
                }
            }
        }
    }
    #[cfg(not(target_os = "macos"))]
    let _ = (harnesses, commands, large);
    Ok(())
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
    use std::io::{Read, Write};
    use std::process::{Command, Stdio};

    use super::{Commands, Harnesses, available_memory_percent, look};

    /// Each program writes a byte when it is ready. One child leaves the group.
    #[test]
    fn a_command_counts_all_programs_of_its_session_also_after_its_leader() {
        let script = "import os\nos.setsid()\nleader, end = os.pipe()\nfor i in range(5):\n    \
                      if os.fork() == 0:\n        os.close(end)\n        if i == 0: os.setpgid(0, 0)\n        \
                      os.write(1, b\"x\")\n        os.read(leader, 1)\n        os.read(0, 1)\n        \
                      os._exit(0)\nos.write(1, b\"x\")\nos.read(0, 1)\n";
        let mut leader = Command::new("python3")
            .args(["-I", "-c", script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = leader.stdout.as_mut().unwrap();
        output.read_exact(&mut [0; 6]).unwrap();

        let (me, id) = (std::process::id(), leader.id());
        let start = crate::process_start_time(me).unwrap();
        let mut commands = Commands::new();
        let mut seen = |start, note| {
            look(&Harnesses::from([(me, (start, note))]), &mut commands, 6).unwrap();
            let command = commands.get(&id)?;
            Some((command.programs, command.note, command.name.clone()))
        };
        assert_eq!(seen(start + 1, "x"), None, "another harness process");
        let first = seen(start, "first").unwrap();
        assert_eq!((first.0, first.1), (6, "first"));
        assert!(first.2.starts_with(['P', 'p']), "{first:?}");

        leader.stdin.as_mut().unwrap().write_all(b".").unwrap();
        // `wait` would close the input of the children.
        while leader.try_wait().unwrap().is_none() {
            std::thread::yield_now();
        }
        assert_eq!(seen(start, "later"), Some((5, "first", first.2)));
        assert!(available_memory_percent().is_some_and(|percent| percent <= 100));
    }
}
