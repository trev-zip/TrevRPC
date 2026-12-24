//! Names the shared library. Without a name of its own, a program linked against its path looks for
//! it at that path wherever it runs.

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    let os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if matches!(os.as_str(), "android" | "linux") {
        println!("cargo::rustc-cdylib-link-arg=-Wl,-soname,libtrevrpc_ffi.so");
    }
}
