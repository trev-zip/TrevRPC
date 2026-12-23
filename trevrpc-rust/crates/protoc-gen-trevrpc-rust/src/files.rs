//! Which files of a schema to generate messages for, for the tools that generate them next to the
//! services: `trevrpc generate` and `trevrpc-build`.

use std::collections::{BTreeSet, HashMap};

use prost::Message;
use prost_types::{
    DescriptorProto, EnumDescriptorProto, FieldDescriptorProto, FileDescriptorProto,
    FileDescriptorSet,
};

/// The names of the files `own`, and of those that define the messages and enums they use, directly
/// or through other files, in the order of the encoded `FileDescriptorSet`.
///
/// The well-known types are left out, as every protobuf runtime ships them, and so are files
/// imported for their options only, such as `trevrpc/options.proto`.
pub fn used_files(
    descriptor_set: &[u8],
    own: &[impl AsRef<str>],
) -> Result<Vec<String>, prost::DecodeError> {
    let files = FileDescriptorSet::decode(descriptor_set)?.file;
    let mut defined_in = HashMap::new();
    for (index, file) in files.iter().enumerate() {
        let scope = match file.package() {
            "" => String::new(),
            package => format!(".{package}"),
        };
        let messages = file.message_type.iter().map(DescriptorProto::name);
        let enums = file.enum_type.iter().map(EnumDescriptorProto::name);
        for name in messages.chain(enums) {
            defined_in.insert(format!("{scope}.{name}"), index);
        }
    }
    // The file of a type is that of the top-level message it is nested in.
    let file_of = |type_name: &str| {
        let mut name = type_name;
        loop {
            if let Some(index) = defined_in.get(name) {
                return Some(*index);
            }
            name = name.rsplit_once('.')?.0;
        }
    };

    let mut selected = BTreeSet::new();
    let mut pending: Vec<usize> = files
        .iter()
        .enumerate()
        .filter(|(_, file)| own.iter().any(|name| name.as_ref() == file.name()))
        .map(|(index, _)| index)
        .collect();
    while let Some(index) = pending.pop() {
        let Some(file) = files.get(index) else {
            continue;
        };
        if selected.insert(index) {
            pending.extend(
                referenced_types(file)
                    .into_iter()
                    .filter_map(file_of)
                    .filter(|index| {
                        files
                            .get(*index)
                            .is_some_and(|file| !file.name().starts_with("google/protobuf/"))
                    }),
            );
        }
    }
    Ok(selected
        .into_iter()
        .filter_map(|index| files.get(index))
        .map(|file| file.name().to_owned())
        .collect())
}

/// Of the files `names` among `files`, those to generate the `buffa` messages of: the ones whose
/// package none of `extern_paths` (`.package` to a Rust path) maps to another module, as
/// `buffa-codegen` generates every file it is given.
///
/// Fails when an extern path names a message or enum of one of them. `buffa-codegen` generates the
/// type anyway, and implements its traits for the type at the path, which has its own.
pub fn buffa_files(
    files: &[FileDescriptorProto],
    names: &[impl AsRef<str>],
    extern_paths: &[(String, String)],
) -> Result<Vec<String>, String> {
    files
        .iter()
        .filter(|file| {
            names.iter().any(|name| name.as_ref() == file.name())
                && !is_extern_package(file.package(), extern_paths)
        })
        .map(|file| {
            extern_paths
                .iter()
                .find(|(proto_path, _)| defines(file, proto_path))
                .map_or_else(
                    || Ok(file.name().to_owned()),
                    |(proto_path, _)| {
                        Err(format!(
                            "extern path {proto_path}: buffa takes only whole packages from \
                             elsewhere, not a message or enum of one it generates"
                        ))
                    },
                )
        })
        .collect()
}

/// Whether `file` defines the message or enum `type_name`, with a leading dot.
fn defines(file: &FileDescriptorProto, type_name: &str) -> bool {
    let name = match file.package() {
        "" => type_name.strip_prefix('.'),
        package => type_name
            .strip_prefix('.')
            .and_then(|name| name.strip_prefix(package))
            .and_then(|name| name.strip_prefix('.')),
    };
    name.is_some_and(|name| defines_in(&file.message_type, &file.enum_type, name))
}

/// Whether `name`, such as `Outer.Inner`, is among `messages`, the types nested in them, and
/// `enums`.
fn defines_in(messages: &[DescriptorProto], enums: &[EnumDescriptorProto], name: &str) -> bool {
    let message = |name: &str| messages.iter().find(|message| message.name() == name);
    match name.split_once('.') {
        Some((outer, nested)) => message(outer)
            .is_some_and(|outer| defines_in(&outer.nested_type, &outer.enum_type, nested)),
        None => message(name).is_some() || enums.iter().any(|definition| definition.name() == name),
    }
}

/// Whether one of `extern_paths` maps the protobuf package `package`,
/// or a package it is nested in, to another module.
fn is_extern_package(package: &str, extern_paths: &[(String, String)]) -> bool {
    let package = format!(".{package}");
    extern_paths.iter().any(|(proto_path, _)| {
        package
            .strip_prefix(proto_path.as_str())
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
    })
}

/// The messages and enums that the fields, extensions and methods of `file` name, by full name with
/// a leading dot.
fn referenced_types(file: &FileDescriptorProto) -> Vec<&str> {
    let mut types = Vec::new();
    field_types(&file.extension, &mut types);
    for message in &file.message_type {
        message_types(message, &mut types);
    }
    for method in file.service.iter().flat_map(|service| &service.method) {
        types.extend([method.input_type(), method.output_type()]);
    }
    types
}

fn message_types<'a>(message: &'a DescriptorProto, types: &mut Vec<&'a str>) {
    field_types(&message.field, types);
    field_types(&message.extension, types);
    for nested in &message.nested_type {
        message_types(nested, types);
    }
}

fn field_types<'a>(fields: &'a [FieldDescriptorProto], types: &mut Vec<&'a str>) {
    for field in fields {
        types.extend(field.type_name.as_deref());
        types.extend(field.extendee.as_deref());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(name: &str, fields: Vec<FieldDescriptorProto>) -> DescriptorProto {
        DescriptorProto {
            name: Some(name.to_owned()),
            field: fields,
            ..DescriptorProto::default()
        }
    }

    fn field(type_name: &str) -> FieldDescriptorProto {
        FieldDescriptorProto {
            type_name: Some(type_name.to_owned()),
            ..FieldDescriptorProto::default()
        }
    }

    fn file(name: &str, package: &str, message_type: Vec<DescriptorProto>) -> FileDescriptorProto {
        FileDescriptorProto {
            name: Some(name.to_owned()),
            package: Some(package.to_owned()),
            message_type,
            ..FileDescriptorProto::default()
        }
    }

    fn used(file: Vec<FileDescriptorProto>, own: &[&str]) -> Vec<String> {
        used_files(&FileDescriptorSet { file }.encode_to_vec(), own).unwrap()
    }

    #[test]
    fn files_are_used_through_nested_types_and_other_files() {
        let mut outer = message("Outer", vec![field(".deep.Deep")]);
        outer.nested_type = vec![message("Inner", Vec::new())];
        let files = vec![
            file(
                "google/protobuf/empty.proto",
                "google.protobuf",
                vec![message("Empty", Vec::new())],
            ),
            file("deep.proto", "deep", vec![message("Deep", Vec::new())]),
            file("lib.proto", "lib", vec![outer]),
            file("unused.proto", "lib", vec![message("Unused", Vec::new())]),
            file(
                "app.proto",
                "",
                vec![message(
                    "App",
                    vec![field(".lib.Outer.Inner"), field(".google.protobuf.Empty")],
                )],
            ),
        ];
        assert_eq!(
            used(files, &["app.proto"]),
            ["deep.proto", "lib.proto", "app.proto"]
        );
    }

    #[test]
    fn a_file_is_used_by_extending_its_message() {
        let extension = FieldDescriptorProto {
            extendee: Some(".lib.Base".to_owned()),
            ..FieldDescriptorProto::default()
        };
        let lib = || file("lib.proto", "lib", vec![message("Base", Vec::new())]);
        let mut top_level = file("app.proto", "app", Vec::new());
        top_level.extension = vec![extension.clone()];
        let mut scope = message("Scope", Vec::new());
        scope.extension = vec![extension];
        let nested = file("app.proto", "app", vec![scope]);
        for app in [top_level, nested] {
            assert_eq!(
                used(vec![lib(), app], &["app.proto"]),
                ["lib.proto", "app.proto"]
            );
        }
    }

    #[test]
    fn buffa_takes_only_whole_packages_from_elsewhere() {
        let mut outer = message("Outer", Vec::new());
        outer.enum_type = vec![EnumDescriptorProto {
            name: Some("Kind".to_owned()),
            ..EnumDescriptorProto::default()
        }];
        let files = [
            file("lib.proto", "lib", vec![outer]),
            file("bare.proto", "", vec![message("Bare", Vec::new())]),
            file("other.proto", "lib.other", Vec::new()),
        ];
        let select = |names: &[&str], paths: &[&str]| {
            let paths: Vec<(String, String)> = paths
                .iter()
                .map(|path| ((*path).to_owned(), "::x".to_owned()))
                .collect();
            buffa_files(&files, names, &paths)
        };
        let all = ["lib.proto", "bare.proto", "other.proto"];
        assert_eq!(select(&all, &[]).unwrap(), all);
        assert_eq!(
            select(&all, &[".lib.other"]).unwrap(),
            ["lib.proto", "bare.proto"]
        );
        for path in [".lib.Outer", ".lib.Outer.Kind", ".Bare"] {
            let error = select(&all, &[path]).unwrap_err();
            assert!(
                error.starts_with(&format!("extern path {path}: ")),
                "{error}"
            );
        }
        // Types that are not generated, or do not exist.
        for (names, paths) in [
            (&all[..], &[".lib", ".lib.Outer"][..]),
            (&["bare.proto"], &[".lib.Outer"]),
            (&all, &[".lib.Outer.Missing", ".library.Outer"]),
        ] {
            assert!(select(names, paths).is_ok(), "{paths:?}");
        }
    }

    #[test]
    fn an_extern_path_maps_its_package_and_those_nested_in_it() {
        let paths = [(".lib".to_owned(), "::lib".to_owned())];
        assert!(is_extern_package("lib", &paths));
        assert!(is_extern_package("lib.sub", &paths));
        assert!(!is_extern_package("library", &paths));
        assert!(!is_extern_package("app", &paths));
        assert!(!is_extern_package("", &paths));
    }
}
