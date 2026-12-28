//! Checks that `include/trevrpc_swift.h` has the declarations of this version of the crate.
//!
//! Run it with `TREVRPC_UPDATE_BINDINGS=1` to write them.
#![allow(clippy::expect_used, reason = "a test fails by panicking")]

use std::path::Path;

#[test]
fn header_is_current() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let config = cbindgen::Config::from_file(root.join("cbindgen.toml")).expect("a valid config");
    let mut header = Vec::new();
    cbindgen::Builder::new()
        .with_src(root.join("src/ffi.rs"))
        .with_config(config)
        .generate()
        .expect("the crate should have a header")
        .write(&mut header);
    let header = String::from_utf8(header).expect("a UTF-8 header");
    let file = root.join("include/trevrpc_swift.h");
    if std::env::var_os("TREVRPC_UPDATE_BINDINGS").is_some() {
        std::fs::write(&file, &header).expect("the header should be writable");
    }
    let current = std::fs::read_to_string(&file).unwrap_or_default();
    assert!(
        current == header,
        "the header is out of date: run this test with TREVRPC_UPDATE_BINDINGS=1"
    );
}
