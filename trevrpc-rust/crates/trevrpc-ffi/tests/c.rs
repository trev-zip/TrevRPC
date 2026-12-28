//! Compiles `client.c` and `server.c` against the header and both libraries, and runs the former
//! against a server.

// How a program links the libraries differs elsewhere.
#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

mod support;

use std::ffi::OsStr;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::Ordering;

fn compile(source: &Path, program: &Path, args: &[&OsStr]) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let compiler = std::env::var_os("CC").unwrap_or_else(|| "cc".into());
    let output = Command::new(compiler)
        .args(["-std=c11", "-D_POSIX_C_SOURCE=200809L", "-Wall", "-Wextra"])
        .args(["-Werror", "-g", "-I"])
        .arg(root.join("include"))
        .arg(source)
        .arg("-o")
        .arg(program)
        .args(args)
        .output()
        .expect("the C compiler should run");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Compiles `source` against the shared and the static library, into programs in `dir`.
fn programs(source: &str, dir: &Path) -> [(&'static str, tokio::process::Command); 2] {
    let libraries = support::libraries();
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join(source);
    let shared = libraries.join("libtrevrpc_ffi.so");
    let rpath = format!("-Wl,-rpath,{}", libraries.display());
    let archive = libraries.join("libtrevrpc_ffi.a");
    let builds: [(&str, &[&OsStr]); 2] = [
        ("shared", &[shared.as_ref(), rpath.as_ref()]),
        (
            "static",
            &[
                archive.as_ref(),
                "-lm".as_ref(),
                "-lpthread".as_ref(),
                "-ldl".as_ref(),
            ],
        ),
    ];
    builds.map(|(name, args)| {
        let program = dir.join(name);
        compile(&source, &program, args);
        let mut command = tokio::process::Command::new(&program);
        // Cargo's own has an older build of the library first, if there is one.
        command.env("LD_LIBRARY_PATH", &libraries);
        (name, command)
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn c_client_calls_a_server() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    for (name, client) in programs("client.c", dir.path()) {
        let (printed, seen) = support::run(client, dir.path()).await;
        println!("{name}: {printed}");

        // At least the echo, datagram and backpressure calls were finished, and others were
        // cancelled.
        let calls = seen.bidi_calls.load(Ordering::Relaxed);
        let finished = seen.finished.load(Ordering::Relaxed);
        assert!(finished >= 3, "{name}: {finished} calls finished");
        assert!(finished < calls, "{name}: every call finished");
        assert!(
            seen.datagrams.load(Ordering::Relaxed) > 0,
            "{name}: no request arrived as a datagram"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn c_server_answers_calls() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let identities = ["old", "new"].map(|name| {
        let identity = rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()])
            .expect("a self-signed certificate");
        let (cert, key) = (
            dir.path().join(name),
            dir.path().join(format!("{name}.key")),
        );
        std::fs::write(&cert, identity.cert.pem()).expect("a written certificate");
        std::fs::write(&key, identity.signing_key.serialize_pem()).expect("a written key");
        [cert, key]
    });
    for (name, mut server) in programs("server.c", dir.path()) {
        server.args(identities.as_flattened());
        support::finish(&mut server).await;
        println!("{name}: ok");
    }
}
