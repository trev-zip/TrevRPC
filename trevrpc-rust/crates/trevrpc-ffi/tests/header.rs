//! Checks that the declarations of the ABI in C, `include/trevrpc.h`, and in C#,
//! `unity/Runtime/NativeMethods.g.cs`, are those of this version of the crate. The latter leave out the
//! server's, which the Unity package has no use for.
//!
//! Run it with `TREVRPC_UPDATE_BINDINGS=1` to write them.
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

use std::path::Path;

use trevrpc_ffi::TREVRPC_ABI_VERSION;

/// The version of the ABI, and the digest of the declarations that it stands for.
const VERSIONED: (u32, u64) = (10, 0xacc4_b09c_949a_0233);

fn check(path: &str, generated: &str) {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    if std::env::var_os("TREVRPC_UPDATE_BINDINGS").is_some() {
        std::fs::write(&file, generated).expect("the bindings should be writable");
    }
    let current = std::fs::read_to_string(&file).unwrap_or_default();
    assert!(
        current == generated,
        "{path} is out of date: run this test with TREVRPC_UPDATE_BINDINGS=1"
    );
}

#[test]
fn header_is_current() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let config = cbindgen::Config::from_file(root.join("cbindgen.toml")).expect("a valid config");
    let mut header = Vec::new();
    cbindgen::Builder::new()
        .with_src(root.join("src/lib.rs"))
        .with_src(root.join("src/server.rs"))
        .with_config(config)
        .generate()
        .expect("the crate should have a header")
        .write(&mut header);
    let header = String::from_utf8(header).expect("a UTF-8 header");
    check("include/trevrpc.h", &header);

    let current = (TREVRPC_ABI_VERSION, digest(&header));
    assert!(
        current == VERSIONED,
        "the ABI is ({}, {:#018x}), and not VERSIONED: if the declarations changed since \
         the version on main, raise TREVRPC_ABI_VERSION, and then set VERSIONED to that",
        current.0,
        current.1,
    );
}

/// The FNV-1a hash of the declarations in `header`, without its comments and the version.
fn digest(header: &str) -> u64 {
    header
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with("//"))
        .filter(|line| !line.starts_with("#define TREVRPC_ABI_VERSION "))
        .flat_map(|line| line.bytes().chain(*b"\n"))
        .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        })
}

#[test]
fn csharp_is_current() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let file = dir.path().join("NativeMethods.g.cs");
    csbindgen::Builder::default()
        .input_extern_file(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/lib.rs"))
        .csharp_dll_name("trevrpc_ffi")
        // iOS links the static library into the application.
        .csharp_dll_name_if("UNITY_IOS && !UNITY_EDITOR", "__Internal")
        .csharp_namespace("TrevRpc.Native")
        .csharp_class_name("NativeMethods")
        .csharp_generate_const_filter(|name| name == "TREVRPC_ABI_VERSION")
        .generate_csharp_file(&file)
        .expect("the crate should have C# declarations");
    let declarations = std::fs::read_to_string(&file).expect("the declarations");
    check("unity/Runtime/NativeMethods.g.cs", &declarations);
}
