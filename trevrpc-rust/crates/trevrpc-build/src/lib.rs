//! Generates `TrevRPC` services, and the `prost` or `buffa` messages they carry, from a Cargo build
//! script.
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
//! # `buffa`
//!
//! The `buffa` feature adds `Config::buffa_config`, which generates `buffa` messages instead of
//! `prost` ones, for `trevrpc`'s own `buffa` feature. `buffa` also reads editions files, which
//! `prost` and the in-process compiler do not: `Config::protoc` compiles them with `protoc`.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use prost_build::{Service, ServiceGenerator};
use protox::prost::Message;

#[cfg(feature = "buffa")]
mod buffa;
mod schema;

#[cfg(feature = "buffa")]
pub use buffa_codegen;
pub use prost_build;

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
    out_dir: Option<PathBuf>,
    include_file: Option<String>,
    #[cfg(feature = "buffa")]
    buffa: Option<buffa_codegen::CodeGenConfig>,
    #[cfg(feature = "buffa")]
    views: bool,
    #[cfg(feature = "buffa")]
    protoc: bool,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("options", &self.options)
            .field("extern_paths", &self.extern_paths)
            .field("descriptor_set_path", &self.descriptor_set_path)
            .field("out_dir", &self.out_dir)
            .field("include_file", &self.include_file)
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
    ///
    /// With `buffa`, `proto_path` can only be a package: a message or enum of a package it
    /// generates is an error, as `buffa-codegen` generates it either way.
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

    /// Writes the generated files to `path`, which must exist, instead of `OUT_DIR`.
    pub fn out_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.out_dir = Some(path.into());
        self
    }

    /// Also writes a file `name` that includes the others, each in the nested modules of its
    /// package.
    pub fn include_file(mut self, name: &str) -> Self {
        self.include_file = Some(name.to_owned());
        self
    }

    /// Generates the messages with the options of `prost`, such as attributes. Give extern paths to
    /// [`extern_path`](Self::extern_path) instead, as the services need them too.
    ///
    /// Its service generator is replaced, and its options for running `protoc` do nothing.
    pub fn prost_config(mut self, prost: prost_build::Config) -> Self {
        self.prost = prost;
        self
    }

    /// Generates `buffa` messages instead of `prost` ones, with the options of `buffa`: its
    /// `Default`, or a changed one. Give extern paths to [`extern_path`](Self::extern_path)
    /// instead, as the services need them too.
    ///
    /// The generated code needs the `buffa` crate, `buffa-types` for well-known types, and
    /// `trevrpc`'s `buffa` feature. It has a file for each package whatever `file_per_package`
    /// says, and `shared_descriptor_pool` is an error.
    #[cfg(feature = "buffa")]
    pub fn buffa_config(mut self, buffa: buffa_codegen::CodeGenConfig) -> Self {
        self.buffa = Some(buffa);
        self
    }

    /// Decodes `buffa` messages as zero-copy views, the requests of servers and the responses of
    /// clients. Off by default.
    #[cfg(feature = "buffa")]
    pub fn views(mut self, views: bool) -> Self {
        self.views = views;
        self
    }

    /// Compiles the protos with `protoc`, which editions files need: `PROTOC`, or the one on
    /// `PATH`. Off by default, for the in-process compiler.
    #[cfg(feature = "buffa")]
    pub fn protoc(mut self, protoc: bool) -> Self {
        self.protoc = protoc;
        self
    }

    fn option(mut self, key: &str, value: &str) -> Self {
        self.options.push(format!("{key}={value}"));
        self
    }

    /// Generates the messages of `protos` and of the files they import, and the services of
    /// `protos`, into `OUT_DIR` or [`out_dir`](Self::out_dir).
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
        let schema = self.compile(protos, includes)?;
        if let Some(path) = &self.descriptor_set_path {
            fs::write(path, &schema.descriptor_set)?;
        }

        #[cfg(feature = "buffa")]
        if self.buffa.is_none() {
            schema.check_no_editions()?;
        }

        self.options.extend(
            self.extern_paths
                .iter()
                .map(|(proto_path, rust_path)| format!("extern_path={proto_path}={rust_path}")),
        );
        #[cfg(feature = "buffa")]
        {
            if self.buffa.is_some() {
                self.options.push("codec=buffa".to_owned());
            }
            self.options.push(format!("views={}", self.views));
        }
        let names: Vec<&str> = schema.names.iter().map(String::as_str).collect();
        let services = protoc_gen_trevrpc_rust::generate_services(
            &schema.descriptor_set,
            &names,
            &self.options.join(","),
        )?
        .into_iter()
        .map(|file| (file.package, file.content))
        .collect();

        #[cfg(feature = "buffa")]
        if let Some(buffa) = self.buffa.take() {
            return self.generate_buffa(buffa, &schema, services);
        }
        self.generate_prost(&schema, services)
    }

    #[cfg(not(feature = "buffa"))]
    #[allow(clippy::unused_self)]
    fn compile(
        &self,
        protos: &[impl AsRef<Path>],
        includes: &[impl AsRef<Path>],
    ) -> io::Result<schema::Schema> {
        schema::compile_with_protox(protos, includes)
    }

    #[cfg(feature = "buffa")]
    fn compile(
        &self,
        protos: &[impl AsRef<Path>],
        includes: &[impl AsRef<Path>],
    ) -> io::Result<schema::Schema> {
        if self.protoc {
            schema::compile_with_protoc(protos, includes)
        } else {
            schema::compile_with_protox(protos, includes)
        }
    }

    fn generate_prost(
        mut self,
        schema: &schema::Schema,
        services: HashMap<String, String>,
    ) -> io::Result<()> {
        for (proto_path, rust_path) in self.extern_paths {
            self.prost.extern_path(proto_path, rust_path);
        }
        if let Some(path) = self.out_dir {
            self.prost.out_dir(path);
        }
        if let Some(name) = self.include_file {
            self.prost.include_file(name);
        }
        self.prost
            .service_generator(Box::new(GeneratedServices(services)))
            .compile_fds(Message::decode(schema.documented.as_slice())?)
    }

    #[cfg(feature = "buffa")]
    fn generate_buffa(
        self,
        mut buffa: buffa_codegen::CodeGenConfig,
        schema: &schema::Schema,
        services: HashMap<String, String>,
    ) -> io::Result<()> {
        use buffa_codegen::IncludeMode;

        buffa.generate_views |= self.views;
        let (dir, mode) = match self.out_dir {
            Some(dir) => (dir, IncludeMode::Relative("")),
            None => (
                std::env::var_os("OUT_DIR")
                    .map(PathBuf::from)
                    .ok_or_else(|| io::Error::other("OUT_DIR is not set"))?,
                IncludeMode::OutDir,
            ),
        };
        buffa::generate(
            buffa,
            schema,
            self.extern_paths,
            services,
            &buffa::Output {
                dir: &dir,
                include_file: self.include_file.as_deref().map(|name| (name, mode)),
            },
        )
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
