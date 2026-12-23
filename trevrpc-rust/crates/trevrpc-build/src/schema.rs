//! Compiles protos to descriptors, with `protox` or `protoc`.

use std::io;
use std::path::Path;

use protox::Compiler;
use protox::file::{
    ChainFileResolver, File, FileResolver, GoogleFileResolver, IncludeFileResolver,
};

/// The import name of `TrevRPC`'s schema options, and the file.
const OPTIONS_PROTO: (&str, &str) = (
    "trevrpc/options.proto",
    include_str!("../proto/trevrpc/options.proto"),
);

/// Compiled protos and the files they import.
pub struct Schema {
    /// The names of the protos, as imports name them, which their paths may not be.
    pub names: Vec<String>,
    /// The encoded `FileDescriptorSet`, with the options of extensions, which `prost-types` drops.
    /// It has no comments, as generated validation embeds descriptors.
    pub descriptor_set: Vec<u8>,
    /// The set with source info, from which the messages get their doc comments.
    pub documented: Vec<u8>,
}

#[cfg(feature = "buffa")]
impl Schema {
    /// Fails when a file, imported ones included, is an editions file, on which `prost-build`
    /// panics. Only `protoc` compiles one.
    pub fn check_no_editions(&self) -> io::Result<()> {
        let files = crate::buffa::decode(&self.descriptor_set)?.file;
        files
            .iter()
            .find(|file| file.syntax.as_deref() == Some("editions"))
            .map_or(Ok(()), |file| {
                Err(io::Error::other(format!(
                    "{}: prost cannot read editions files, which need Config::buffa_config",
                    crate::buffa::name(file)
                )))
            })
    }
}

/// Compiles `protos` in-process, which cannot be editions files.
pub fn compile_with_protox(
    protos: &[impl AsRef<Path>],
    includes: &[impl AsRef<Path>],
) -> io::Result<Schema> {
    let mut resolver = ChainFileResolver::new();
    for include in includes {
        resolver.add(IncludeFileResolver::new(include.as_ref().to_owned()));
    }
    resolver.add(OptionsResolver);
    resolver.add(GoogleFileResolver::new());
    let mut compiler = Compiler::with_file_resolver(resolver);
    compiler.include_imports(true);
    compiler.open_files(protos).map_err(protox_error)?;

    for path in compiler.files().filter_map(|file| file.path()) {
        println!("cargo:rerun-if-changed={}", path.display());
    }
    let names = compiler
        .files()
        .filter(|file| !file.is_import())
        .map(|file| file.name().to_owned())
        .collect();
    let descriptor_set = compiler.encode_file_descriptor_set();
    compiler.include_source_info(true);
    Ok(Schema {
        names,
        descriptor_set,
        documented: compiler.encode_file_descriptor_set(),
    })
}

/// The error of a proto that does not compile, which says what an editions file needs.
fn protox_error(error: protox::Error) -> io::Error {
    if error.to_string().ends_with("found 'edition'") {
        // Debug has the file and line.
        io::Error::other(format!(
            "{error:?}: editions files need Config::buffa_config and Config::protoc, of \
             trevrpc-build's buffa feature"
        ))
    } else {
        io::Error::other(error)
    }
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

/// Compiles `protos` with the `protoc` that `prost-build` would run: `PROTOC`, or the one on
/// `PATH`, with the well-known types of `PROTOC_INCLUDE` if it is set.
#[cfg(feature = "buffa")]
pub fn compile_with_protoc(
    protos: &[impl AsRef<Path>],
    includes: &[impl AsRef<Path>],
) -> io::Result<Schema> {
    println!("cargo:rerun-if-env-changed=PROTOC");
    println!("cargo:rerun-if-env-changed=PROTOC_INCLUDE");

    let dir = tempfile::Builder::new().prefix("trevrpc-build").tempdir()?;
    let carried = dir.path().join("include");
    let (options, source) = OPTIONS_PROTO;
    let options = carried.join(options);
    if let Some(parent) = options.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(options, source)?;
    let output = dir.path().join("descriptor_set");

    let executable = prost_build::protoc_from_env();
    let mut command = std::process::Command::new(&executable);
    command.args(["--include_imports", "--include_source_info", "-o"]);
    command.arg(&output);
    for include in includes {
        command.arg("-I").arg(include.as_ref());
    }
    if let Some(include) = prost_build::protoc_include_from_env() {
        command.arg("-I").arg(include);
    }
    // After the others, so that an include path's own copy comes first.
    command.arg("-I").arg(&carried);
    command.args(protos.iter().map(AsRef::as_ref));
    let result = command.output().map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            io::Error::new(error.kind(), prost_build::error_message_protoc_not_found())
        } else {
            io::Error::new(
                error.kind(),
                format!("failed to run {}: {error}", executable.display()),
            )
        }
    })?;
    if !result.status.success() {
        return Err(io::Error::other(format!(
            "protoc failed: {}",
            String::from_utf8_lossy(&result.stderr).trim_end()
        )));
    }

    let documented = std::fs::read(&output)?;
    let files = crate::buffa::decode(&documented)?.file;
    let resolvers: Vec<IncludeFileResolver> = includes
        .iter()
        .map(|include| IncludeFileResolver::new(include.as_ref().to_owned()))
        .collect();
    let names = protos
        .iter()
        .map(|proto| {
            let proto = proto.as_ref();
            // protoc takes a path in an include path, or relative to one.
            let name = resolvers
                .iter()
                .find_map(|include| include.resolve_path(proto))
                .unwrap_or_else(|| proto.to_string_lossy().replace('\\', "/"));
            if files.iter().any(|file| crate::buffa::name(file) == name) {
                Ok(name)
            } else {
                Err(io::Error::other(format!(
                    "protoc compiled no file named {name}"
                )))
            }
        })
        .collect::<io::Result<_>>()?;
    for file in &files {
        let path = includes
            .iter()
            .map(|include| include.as_ref().join(crate::buffa::name(file)))
            .find(|path| path.exists());
        if let Some(path) = path {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
    Ok(Schema {
        names,
        descriptor_set: crate::buffa::without_source_info(&documented)?,
        documented,
    })
}
