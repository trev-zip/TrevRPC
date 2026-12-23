//! Generates `buffa` messages, which `buffa-codegen` returns as files, where `prost-build` writes
//! them.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::Path;

use buffa::Message as _;
use buffa_codegen::generated::descriptor::{FileDescriptorProto, FileDescriptorSet};
use buffa_codegen::{CodeGenConfig, IncludeMode};
use protox::prost::Message as _;

use crate::schema::Schema;

/// Where the generated files go.
pub struct Output<'a> {
    pub dir: &'a Path,
    /// The file that includes the others, and how it names them.
    pub include_file: Option<(&'a str, IncludeMode<'a>)>,
}

/// Writes a file for each package, with its messages and then its `services`, by package.
pub fn generate(
    mut config: CodeGenConfig,
    schema: &Schema,
    extern_paths: Vec<(String, String)>,
    mut services: HashMap<String, String>,
    output: &Output<'_>,
) -> io::Result<()> {
    if config.shared_descriptor_pool {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "buffa's shared_descriptor_pool is not supported",
        ));
    }
    config.file_per_package = true;
    config.extern_paths.extend(extern_paths);

    let files = decode(&schema.documented)?.file;
    let messages = protoc_gen_trevrpc_rust::buffa_files(
        &prost_types::FileDescriptorSet::decode(schema.descriptor_set.as_slice())?.file,
        &protoc_gen_trevrpc_rust::used_files(&schema.descriptor_set, &schema.names)?,
        &config.extern_paths,
    )
    .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let (generated, warnings) =
        buffa_codegen::generate_with_diagnostics(&files, &messages, &config)
            .map_err(io::Error::other)?;
    for warning in warnings {
        println!("cargo:warning=buffa: {warning}");
    }

    let mut packages: Vec<(String, String, String)> = generated
        .into_iter()
        .map(|file| {
            let services = services.remove(&file.package).unwrap_or_default();
            (file.name, file.package, file.content + &services)
        })
        .collect();
    // The packages whose messages are all elsewhere.
    packages.extend(services.into_iter().map(|(package, services)| {
        (
            buffa_codegen::package_to_filename(&package),
            package,
            services,
        )
    }));

    for (name, _, content) in &packages {
        fs::write(output.dir.join(name), content)?;
    }
    if let Some((include_file, mode)) = output.include_file {
        let entries: Vec<(&str, &str)> = packages
            .iter()
            .map(|(name, package, _)| (name.as_str(), package.as_str()))
            .collect();
        fs::write(
            output.dir.join(include_file),
            buffa_codegen::generate_module_tree(&entries, mode, false),
        )?;
    }
    Ok(())
}

/// The encoded `FileDescriptorSet` without its source info. It keeps the options of extensions,
/// which `buffa` holds as unknown fields.
pub fn without_source_info(descriptor_set: &[u8]) -> io::Result<Vec<u8>> {
    let mut set = decode(descriptor_set)?;
    for file in &mut set.file {
        file.source_code_info = buffa::MessageField::default();
    }
    Ok(set.encode_to_vec())
}

pub fn decode(descriptor_set: &[u8]) -> io::Result<FileDescriptorSet> {
    let options = buffa_codegen::tooling_decode_options().map_err(io::Error::other)?;
    options.decode_from_slice(descriptor_set).map_err(|error| {
        io::Error::other(buffa_codegen::decode_failure(
            "FileDescriptorSet",
            &error,
            options.element_memory_limit(),
        ))
    })
}

/// The name imports have for `file`.
pub fn name(file: &FileDescriptorProto) -> &str {
    file.name.as_deref().unwrap_or_default()
}
