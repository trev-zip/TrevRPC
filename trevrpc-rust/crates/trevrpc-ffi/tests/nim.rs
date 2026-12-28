//! Compiles the tests of trevrpc-nim, in `trevrpc-nim/tests`, against the header and the static
//! library, as debug and as release builds. The client's runs against a server, and the server's
//! calls itself.

// How a program links the library differs elsewhere.
#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

mod support;

use std::path::Path;
use std::sync::atomic::Ordering;

use tokio::process::Command;

/// Compiles the test `name` with `args`, to a program in `dir`.
async fn compile(name: &str, args: &[&str], dir: &Path) -> Command {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let package = root.join("../../../trevrpc-nim");
    let archive = support::libraries().join("libtrevrpc_ffi.a");
    let program = dir.join(name);
    let mut compiler = Command::new("nim");
    compiler
        .args(["c", "--hints:off"])
        .args(args)
        .arg(format!("--nimcache:{}", dir.join("nimcache").display()))
        .arg(format!("--path:{}", package.join("src").display()))
        .arg(format!("--passC:-I{}", root.join("include").display()))
        .arg(format!("--passL:{} -lm -lpthread -ldl", archive.display()))
        .arg(format!("-o:{}", program.display()));
    // Where nimble installed chronos, unless that is the default.
    if let Some(packages) = std::env::var_os("TREVRPC_NIMBLE_PACKAGES") {
        compiler.arg(format!("--NimblePath:{}", Path::new(&packages).display()));
    }
    let built = compiler
        .arg(package.join("tests").join(name).with_extension("nim"))
        .output()
        .await
        .expect("nim should run");
    assert!(
        built.status.success(),
        "{}{}",
        String::from_utf8_lossy(&built.stdout),
        String::from_utf8_lossy(&built.stderr)
    );
    Command::new(&program)
}

const BUILDS: [(&str, &[&str]); 2] = [("debug", &[]), ("release", &["-d:release"])];

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Nim 2.2 and chronos"]
async fn nim_client_calls_a_server() {
    for (build, args) in BUILDS {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let client = compile("client", args, dir.path()).await;
        let (printed, seen) = support::run(client, dir.path()).await;
        println!("{build}: {printed}");
        assert!(
            seen.finished.load(Ordering::Relaxed) >= 6,
            "{build}: the calls that finished their requests should end so"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Nim 2.2 and chronos"]
async fn nim_server_answers_calls() {
    for (build, args) in BUILDS {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let mut server = compile("server", args, dir.path()).await;
        println!("{build}: {}", support::finish(&mut server).await);
    }
}
