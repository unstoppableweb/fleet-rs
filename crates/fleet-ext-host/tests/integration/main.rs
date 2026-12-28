//! Runs the built worker as a real process. No test sends a signal.
#![cfg(unix)]

use std::io::{Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};
use std::time::Duration;

const WORKER: &str = env!("CARGO_BIN_EXE_fleet-ext-host");

#[test]
fn ends_when_its_parent_is_gone_while_its_input_stays_open() {
    let (mut socket, worker) = UnixStream::pair().unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    // The shell is the parent. It exits when this test closes its input.
    let mut shell = Command::new("/bin/sh")
        .args(["-c", r#""$0" $$ <&1 & read _"#, WORKER])
        .stdin(Stdio::piped())
        .stdout(OwnedFd::from(worker))
        .spawn()
        .unwrap();
    let request = br#"{"id":1,"request":{}}"#;
    socket.write_all(b"\0\0\0\x16\x01").unwrap();
    socket.write_all(request).unwrap();
    let mut reply = [0; 42];
    socket.read_exact(&mut reply).unwrap();
    assert_eq!(&reply[5..], br#"{"id":1,"reply":{"error":"protocol"}}"#);

    drop(shell.stdin.take());
    shell.wait().unwrap();
    let count = socket.read(&mut reply).expect("the worker still runs");
    assert_eq!(count, 0);
}

#[test]
fn refuses_to_start_without_its_real_parent() {
    let other = std::os::unix::process::parent_id().to_string();
    for args in [&[][..], &["x"], &[other.as_str()]] {
        let output = Command::new(WORKER)
            .args(args)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{args:?}");
        assert_eq!(output.stdout, b"");
    }
}
