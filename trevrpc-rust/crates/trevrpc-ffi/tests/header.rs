//! Checks that the declarations of the ABI in C, `include/trevrpc.h`, and in C#,
//! `unity/Runtime/NativeMethods.g.cs`, are those of this version of the crate. The latter leave out the
//! server's, which the Unity package has no use for.
//!
//! Run it with `TREVRPC_UPDATE_BINDINGS=1` to write them.
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

use std::path::Path;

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
