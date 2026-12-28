//! Python provides its functions when it loads the module, which macOS's linker has to be told.
fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    pyo3_build_config::add_extension_module_link_args();
}
