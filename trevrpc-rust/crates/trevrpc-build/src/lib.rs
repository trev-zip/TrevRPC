//! Generates `TrevRPC` services, and the `prost` messages they carry, from a Cargo build script.
//!
//! The protos are compiled in-process, so a build needs neither `protoc` nor a plugin on `PATH`.
//! In `build.rs`:
//!
//! ```no_run
//! fn main() -> std::io::Result<()> {
//!     trevrpc_build::compile_protos(&["proto/greeter.proto"], &["proto"])
//! }
//! ```
//!
//! The messages and services of each protobuf package go to one file in `OUT_DIR`, named after the
//! package, which the crate includes in a module:
//!
//! ```ignore
//! pub mod greeter {
//!     include!(concat!(env!("OUT_DIR"), "/example.greeter.rs"));
//! }
//! ```
//!
//! [`Config`] has the generator's options, and takes a [`prost_build::Config`] for those of the
//! messages.
//!
//! `trevrpc/options.proto`, with the `(trevrpc.method)` option, can be imported without an include
//! path, as the well-known types can. An include path's own copy comes first.
//!
//! Only proto2 and proto3 files are supported, as `prost` does not read editions.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use prost_build::{Service, ServiceGenerator};
use protox::Compiler;
use protox::file::{
    ChainFileResolver, File, FileResolver, GoogleFileResolver, IncludeFileResolver,
};

pub use prost_build;

/// The import name of `TrevRPC`'s schema options, and the file.
const OPTIONS_PROTO: (&str, &str) = (
    "trevrpc/options.proto",
    include_str!("../proto/trevrpc/options.proto"),
);

/// Generates the messages and services of `protos` into `OUT_DIR`, with the default [`Config`].
///
/// See [`Config::compile_protos`].
///
/// # Errors
///
/// Returns an error when a proto does not compile or the generated code cannot be written.
pub fn compile_protos(
    protos: &[impl AsRef<Path>],
    includes: &[impl AsRef<Path>],
) -> io::Result<()> {
    Config::new().compile_protos(protos, includes)
}

/// How to generate the messages and services.
///
/// ```no_run
/// # fn main() -> std::io::Result<()> {
/// let mut prost = trevrpc_build::prost_build::Config::new();
/// prost.bytes(["."]);
///
/// trevrpc_build::Config::new()
///     .validate(true)
///     .prost_config(prost)
///     .compile_protos(&["proto/greeter.proto"], &["proto"])
/// # }
/// ```
#[derive(Default)]
#[must_use = "a Config generates nothing until compile_protos"]
pub struct Config {
    prost: prost_build::Config,
    /// The options of the services' generator, as `protoc` passes them: `key=value`.
    options: Vec<String>,
    extern_paths: Vec<(String, String)>,
    descriptor_set_path: Option<PathBuf>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("options", &self.options)
            .field("extern_paths", &self.extern_paths)
            .field("descriptor_set_path", &self.descriptor_set_path)
            .finish_non_exhaustive()
    }
}

impl Config {
    /// The default options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Checks the requests whose messages carry `buf.validate` rules, which needs the
    /// `trevrpc-protovalidate` crate, and `protoc` to build it. Off by default.
    ///
    /// The protos import `buf/validate/validate.proto`, which must be on an include path.
    pub fn validate(self, validate: bool) -> Self {
        self.option("validate", &validate.to_string())
    }

    /// Takes the messages of `proto_path`, a package such as `.common.v1` or a message in one, from
    /// `rust_path` instead of generating them, in messages and services alike.
    pub fn extern_path(mut self, proto_path: &str, rust_path: &str) -> Self {
        self.extern_paths
            .push((proto_path.to_owned(), rust_path.to_owned()));
        self
    }

    /// The module that holds a module for each protobuf package, `crate` by default. A service
    /// finds the messages of other packages through it: with `crate::pb`, those of `common.v1` are
    /// in `crate::pb::common::v1`.
    pub fn package_root(self, path: &str) -> Self {
        self.option("package_root", path)
    }

    /// The path of the `trevrpc` crate, `::trevrpc` by default.
    pub fn runtime_path(self, path: &str) -> Self {
        self.option("runtime_path", path)
    }

    /// Writes the encoded `FileDescriptorSet` of the protos and every file they import to `path`,
    /// with the options extensions define, such as `(trevrpc.method)` and `buf.validate` rules.
    pub fn file_descriptor_set_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.descriptor_set_path = Some(path.into());
        self
    }

    /// Generates the messages with the options of `prost`, such as attributes and the output
    /// directory. Give extern paths to [`extern_path`](Self::extern_path) instead, as the services
    /// need them too.
    ///
    /// Its service generator is replaced, and its options for running `protoc` do nothing.
    pub fn prost_config(mut self, prost: prost_build::Config) -> Self {
        self.prost = prost;
        self
    }

    fn option(mut self, key: &str, value: &str) -> Self {
        self.options.push(format!("{key}={value}"));
        self
    }

    /// Generates the messages of `protos` and of every file they import, and the services of
    /// `protos`, into `OUT_DIR` or the output directory of the `prost` configuration.
    ///
    /// Imports are looked up in `includes`. Each of `protos` is a path in one of `includes`, or
    /// relative to one. Tells Cargo to run the build script again when one of the files changes,
    /// which stops it from running on changes to any other file of the package: print
    /// `cargo:rerun-if-changed` for others the script reads.
    ///
    /// # Errors
    ///
    /// Returns an error when a proto does not compile, an option is not valid, or the generated
    /// code cannot be written.
    pub fn compile_protos(
        mut self,
        protos: &[impl AsRef<Path>],
        includes: &[impl AsRef<Path>],
    ) -> io::Result<()> {
        let mut compiler = compiler(includes);
        compiler.open_files(protos).map_err(io::Error::other)?;
        for path in compiler.files().filter_map(|file| file.path()) {
            println!("cargo:rerun-if-changed={}", path.display());
        }

        // The encoded set keeps the options of extensions, which prost_types drops. It leaves out
        // the comments, as generated validation embeds descriptors.
        let descriptor_set = compiler.encode_file_descriptor_set();
        if let Some(path) = &self.descriptor_set_path {
            fs::write(path, &descriptor_set)?;
        }

        for (proto_path, rust_path) in self.extern_paths {
            self.prost.extern_path(&proto_path, &rust_path);
            self.options
                .push(format!("extern_path={proto_path}={rust_path}"));
        }
        // By the names imports use, which the paths given may not be.
        let names: Vec<&str> = compiler
            .files()
            .filter(|file| !file.is_import())
            .map(protox::file::FileMetadata::name)
            .collect();
        let services = protoc_gen_trevrpc_rust::generate_services(
            &descriptor_set,
            &names,
            &self.options.join(","),
        )?
        .into_iter()
        .map(|file| (file.package, file.content))
        .collect();
        self.prost
            .service_generator(Box::new(GeneratedServices(services)));

        // The messages' doc comments come from the source info.
        compiler.include_source_info(true);
        self.prost.compile_fds(compiler.file_descriptor_set())
    }
}

/// A compiler that finds imports in `includes`, and then among the files it carries.
fn compiler(includes: &[impl AsRef<Path>]) -> Compiler {
    let mut resolver = ChainFileResolver::new();
    for include in includes {
        resolver.add(IncludeFileResolver::new(include.as_ref().to_owned()));
    }
    resolver.add(OptionsResolver);
    resolver.add(GoogleFileResolver::new());
    let mut compiler = Compiler::with_file_resolver(resolver);
    compiler.include_imports(true);
    compiler
}

/// Resolves [`OPTIONS_PROTO`].
struct OptionsResolver;

impl FileResolver for OptionsResolver {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        let (options, source) = OPTIONS_PROTO;
        if name == options {
            File::from_source(name, source)
        } else {
            Err(protox::Error::file_not_found(name))
        }
    }
}

/// The generated services by protobuf package, which it appends to the package's messages.
struct GeneratedServices(HashMap<String, String>);

impl ServiceGenerator for GeneratedServices {
    fn generate(&mut self, _service: Service, _buf: &mut String) {}

    fn finalize_package(&mut self, package: &str, buf: &mut String) {
        if let Some(services) = self.0.remove(package) {
            buf.push_str(&services);
        }
    }
}
