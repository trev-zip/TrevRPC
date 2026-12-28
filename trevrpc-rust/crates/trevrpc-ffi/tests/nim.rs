//! Compiles the test of the Nim client, trevrpc-nim/tests/client.nim, against the header and the
//! static library, as a debug and as a release build, and runs it against a server.

// How a program links the library differs elsewhere.
#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

mod support;

use std::path::Path;
use std::sync::atomic::Ordering;

use tokio::process::Command;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Nim 2.2 and chronos"]
async fn nim_client_calls_a_server() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let package = root.join("../../../trevrpc-nim");
    let archive = support::libraries().join("libtrevrpc_ffi.a");
    for (name, args) in [("debug", &[][..]), ("release", &["-d:release"][..])] {
        let program = dir.path().join(name);
        let mut compiler = Command::new("nim");
        compiler
            .args(["c", "--hints:off"])
            .args(args)
            .arg(format!(
                "--nimcache:{}",
                dir.path().join("nimcache").join(name).display()
            ))
            .arg(format!("--path:{}", package.join("src").display()))
            .arg(format!("--passC:-I{}", root.join("include").display()))
            .arg(format!("--passL:{} -lm -lpthread -ldl", archive.display()))
            .arg(format!("-o:{}", program.display()));
        // Where nimble installed chronos, unless that is the default.
        if let Some(packages) = std::env::var_os("TREVRPC_NIMBLE_PACKAGES") {
            compiler.arg(format!("--NimblePath:{}", Path::new(&packages).display()));
        }
        let built = compiler
            .arg(package.join("tests/client.nim"))
            .output()
            .await
            .expect("nim should run");
        assert!(
            built.status.success(),
            "{}{}",
            String::from_utf8_lossy(&built.stdout),
            String::from_utf8_lossy(&built.stderr)
        );

        let (printed, seen) = support::run(Command::new(&program), dir.path()).await;
        println!("{name}: {printed}");
        assert!(
            seen.finished.load(Ordering::Relaxed) >= 6,
            "{name}: the calls that finished their requests should end so"
        );
    }
}
