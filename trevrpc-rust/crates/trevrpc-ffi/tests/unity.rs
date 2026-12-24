//! Compiles the Unity package as Unity does, C# 9 against .NET Standard 2.1, and runs a C# client that
//! uses it against a server. The `trevrpc-rust-unity` check runs it.

// Where a program looks for the library differs elsewhere.
#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

mod support;

use std::path::Path;
use std::sync::atomic::Ordering;

use tokio::process::Command;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the .NET 11 SDK"]
async fn csharp_client_calls_a_server() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let project = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/csharp/client/Client.csproj");
    let built = Command::new("dotnet")
        .arg("build")
        .arg(project)
        .args(["--artifacts-path".as_ref(), dir.path()])
        // Neither needs a package, so that the build needs no network: compiling ahead of time
        // would, and so would an executable that starts without dotnet.
        .args(["-p:PublishAot=false", "-p:UseAppHost=false"])
        // The compiler server would outlive the test.
        .args(["-p:UseSharedCompilation=false", "-nodeReuse:false"])
        .env("DOTNET_CLI_HOME", dir.path())
        .env("DOTNET_CLI_TELEMETRY_OPTOUT", "1")
        .output()
        .await
        .expect("dotnet should run");
    assert!(
        built.status.success(),
        "{}{}",
        String::from_utf8_lossy(&built.stdout),
        String::from_utf8_lossy(&built.stderr)
    );

    let mut client = Command::new("dotnet");
    client
        .arg(dir.path().join("bin/Client/debug/Client.dll"))
        .env("LD_LIBRARY_PATH", support::libraries());
    let (printed, seen) = support::run(client, dir.path()).await;
    println!("{printed}");
    assert!(
        seen.finished.load(Ordering::Relaxed) >= 2,
        "the echo and state calls should finish"
    );
}
