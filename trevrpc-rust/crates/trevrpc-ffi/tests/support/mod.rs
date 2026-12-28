//! Runs the programs of these tests, with a server to call.

mod echo;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::process::Command;

pub use echo::Seen;

/// Runs `program`, which must exit with success, and returns what it printed.
pub async fn finish(program: &mut Command) -> String {
    let output = program.kill_on_drop(true).output();
    let output = tokio::time::timeout(Duration::from_mins(1), output)
        .await
        .expect("the program should finish")
        .expect("the program should run");
    let printed = String::from_utf8_lossy(&output.stdout).into_owned();
    let errors = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{printed}{errors}");
    // Such as a panic of the library, which it catches.
    assert_eq!(errors, "", "the program should print no errors");
    printed
}

/// Runs `client` with the URL and the root certificate of a server of its own, which must exit with
/// success, and returns what it printed and what the server saw.
pub async fn run(mut client: Command, dir: &Path) -> (String, Arc<Seen>) {
    let serving = echo::Serving::start(dir);
    client.arg(&serving.url).arg(&serving.roots);
    let printed = finish(&mut client).await;
    (printed, serving.end().await)
}

/// The directory cargo built the crate's libraries in, next to the test.
pub fn libraries() -> PathBuf {
    let test = std::env::current_exe().expect("the test has a path");
    test.ancestors()
        .find(|dir| dir.join("libtrevrpc_ffi.so").exists())
        .expect("cargo should have built the shared library")
        .to_owned()
}
