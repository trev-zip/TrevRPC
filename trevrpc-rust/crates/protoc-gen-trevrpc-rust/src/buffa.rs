//! The Rust paths of the messages and enums that `buffa` generates. `buffa-codegen` names types and
//! the modules of nested types by rules of its own, which depend on the names around them, so its
//! own resolver answers for them.

use buffa_codegen::CodeGenConfig;
use buffa_codegen::context::CodeGenContext;
use buffa_codegen::generated::descriptor::FileDescriptorSet;
use buffa_codegen::idents::{escape_mod_ident, is_proto_identifier};
use prost::Message as _;
use prost_types::FileDescriptorProto;

use crate::{RustPath, TypeNames, find_extern_path, full_message_name};

/// Calls `index` with the names of the types that `files` define, of which those that
/// `extern_paths` (a protobuf path with a leading dot to a Rust path) cover are elsewhere.
pub fn with_names<T>(
    files: &[FileDescriptorProto],
    extern_paths: &[(String, String)],
    index: impl FnOnce(&dyn TypeNames) -> Result<T, String>,
) -> Result<T, String> {
    let set = prost_types::FileDescriptorSet {
        file: files.to_vec(),
    }
    .encode_to_vec();
    let options = buffa_codegen::tooling_decode_options()?;
    let set: FileDescriptorSet = options.decode_from_slice(&set).map_err(|error| {
        buffa_codegen::decode_failure("FileDescriptorSet", &error, options.element_memory_limit())
    })?;
    let mut config = CodeGenConfig::default();
    config.extern_paths = extern_paths.to_vec();
    index(&BuffaNames {
        context: CodeGenContext::for_generate(&set.file, &[], &config),
        extern_paths,
    })
}

struct BuffaNames<'a> {
    context: CodeGenContext<'a>,
    extern_paths: &'a [(String, String)],
}

impl TypeNames for BuffaNames<'_> {
    fn package_module(&self, segment: &str) -> String {
        escape_mod_ident(segment)
    }

    fn type_path(&self, package: &str, parents: &[String], name: &str) -> Result<RustPath, String> {
        let full_name = full_message_name(package, parents, name);
        let mapped = find_extern_path(&full_name, self.extern_paths).is_some();
        let path = if mapped {
            self.context.rust_type(&full_name).map(str::to_owned)
        } else {
            self.context.rust_type_relative(&full_name, package, 0)
        }
        .map(|path| escape_path(&path))
        .ok_or_else(|| format!("buffa has no Rust path for protobuf type {full_name:?}"))?;
        // The types that buffa's own crates have, such as the well-known types, are at a path from
        // the root.
        let elsewhere = mapped || path.starts_with("::");
        Ok(if elsewhere {
            RustPath::Elsewhere(path)
        } else {
            RustPath::InPackage(path)
        })
    }
}

/// `path` with its keywords as raw identifiers, which `buffa` leaves to the code that writes it.
fn escape_path(path: &str) -> String {
    path.split("::")
        .map(|segment| match segment {
            "crate" | "self" | "super" => segment.to_owned(),
            _ if is_proto_identifier(segment) => escape_mod_ident(segment),
            // The start of a path from the root, or an identifier that is raw already.
            _ => segment.to_owned(),
        })
        .collect::<Vec<_>>()
        .join("::")
}
