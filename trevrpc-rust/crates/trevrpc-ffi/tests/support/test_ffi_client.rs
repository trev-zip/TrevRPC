//! Runs a program that tests a client, such as trevrpc-nim's, against the Echo server of this crate's
//! tests:
//!
//! usage: `test_ffi_client [--finished=MINIMUM] PROGRAM [ARGUMENTS]`
//!
//! The program gets the server's URL and the file with its root certificate as its last arguments. It
//! must exit with success within a minute, print no errors, and end every call. The server must have
//! seen at least `MINIMUM` bidirectional calls finish their requests, rather than be cancelled.
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

mod echo;

use std::io::Read as _;
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

const USAGE: &str = "usage: test_ffi_client [--finished=MINIMUM] PROGRAM [ARGUMENTS]";
const TIMEOUT: Duration = Duration::from_mins(1);

#[tokio::main]
async fn main() {
    let mut arguments = std::env::args_os().skip(1).peekable();
    let minimum = arguments
        .next_if(|argument| argument.to_string_lossy().starts_with("--finished="))
        .map_or(0, |argument| {
            let argument = argument.to_string_lossy();
            let minimum = argument.trim_start_matches("--finished=");
            minimum.parse::<u64>().expect(USAGE)
        });
    let program = arguments.next().expect(USAGE);
    let dir = std::env::temp_dir().join(format!("test_ffi_client-{}", std::process::id()));
    std::fs::create_dir(&dir).expect("a temporary directory");
    let serving = echo::Serving::start(&dir);

    let mut client = Command::new(program)
        .args(arguments)
        .arg(&serving.url)
        .arg(&serving.roots)
        .stderr(Stdio::piped())
        .spawn()
        .expect("the program should run");
    let mut stderr = client.stderr.take().expect("its errors are piped");
    let errors = std::thread::spawn(move || {
        let mut errors = Vec::new();
        let _ = stderr.read_to_end(&mut errors);
        String::from_utf8_lossy(&errors).into_owned()
    });
    let started = Instant::now();
    let status = loop {
        if let Some(status) = client.try_wait().expect("the program can be waited for") {
            break Some(status);
        }
        if started.elapsed() > TIMEOUT {
            let _ = client.kill();
            let _ = client.wait();
            break None;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let errors = errors.join().expect("the errors can be read");
    std::fs::remove_dir_all(&dir).expect("the directory can be removed");
    assert!(
        status.is_some_and(|status| status.success()),
        "the program failed or did not finish: {status:?}\n{errors}"
    );
    // Such as a panic of the library, which it catches.
    assert_eq!(errors, "", "the program should print no errors");
    let finished = serving.end().await.finished.load(Ordering::Relaxed);
    assert!(
        finished >= minimum,
        "{finished} calls finished their requests, and not at least {minimum}"
    );
}
