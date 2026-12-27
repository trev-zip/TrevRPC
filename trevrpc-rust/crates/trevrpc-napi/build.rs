//! Node.js provides Node-API's functions when it loads the addon. macOS's linker has to be told, and
//! on Windows napi looks them up itself (see its dyn-symbols feature in Cargo.toml).
fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    // napi's macros ask for it.
    println!("cargo::rustc-check-cfg=cfg(napi_wasi_threads)");
    if std::env::var("CARGO_CFG_TARGET_VENDOR").is_ok_and(|vendor| vendor == "apple") {
        println!("cargo::rustc-cdylib-link-arg=-Wl,-undefined,dynamic_lookup");
    }
}
