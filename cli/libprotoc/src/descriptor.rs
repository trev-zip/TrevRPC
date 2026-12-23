//! The parts of `google/protobuf/descriptor.proto` that the CLI reads from the compiled files: the
//! imports, the proto3 optional fields, the edition, and the file options that name the generated
//! code's packages. Decoding only these keeps every file of every edition readable, whatever else
//! it holds.

use prost::Message;

/// `Edition.EDITION_PROTO2`.
pub const EDITION_PROTO2: i32 = 998;
/// `Edition.EDITION_PROTO3`.
pub const EDITION_PROTO3: i32 = 999;
/// `Edition.EDITION_2023`, the first edition.
pub const EDITION_2023: i32 = 1000;
/// `Edition.EDITION_2024`.
pub const EDITION_2024: i32 = 1001;

/// A `FileDescriptorProto`.
#[derive(Clone, PartialEq, Message)]
pub struct File {
    #[prost(string, optional, tag = "1")]
    pub name: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub package: Option<String>,
    #[prost(string, repeated, tag = "3")]
    pub dependency: Vec<String>,
    #[prost(message, repeated, tag = "4")]
    pub message_type: Vec<MessageType>,
    #[prost(message, optional, tag = "8")]
    pub options: Option<FileOptions>,
    #[prost(string, optional, tag = "12")]
    pub syntax: Option<String>,
    #[prost(int32, optional, tag = "14")]
    pub edition: Option<i32>,
    /// The files imported with `import option`, only for their options.
    #[prost(string, repeated, tag = "15")]
    pub option_dependency: Vec<String>,
}

/// The `FileOptions` that name the packages of the generated code.
#[derive(Clone, PartialEq, Message)]
pub struct FileOptions {
    #[prost(string, optional, tag = "1")]
    pub java_package: Option<String>,
    #[prost(bool, optional, tag = "10")]
    pub java_multiple_files: Option<bool>,
    #[prost(string, optional, tag = "11")]
    pub go_package: Option<String>,
}

/// A `DescriptorProto`.
#[derive(Clone, PartialEq, Message)]
pub struct MessageType {
    #[prost(message, repeated, tag = "2")]
    pub field: Vec<Field>,
    #[prost(message, repeated, tag = "3")]
    pub nested_type: Vec<MessageType>,
}

/// A `FieldDescriptorProto`.
#[derive(Clone, PartialEq, Message)]
pub struct Field {
    #[prost(bool, optional, tag = "17")]
    pub proto3_optional: Option<bool>,
}

impl File {
    /// The edition, with `EDITION_PROTO2` and `EDITION_PROTO3` for the syntaxes before editions.
    #[must_use]
    pub fn effective_edition(&self) -> i32 {
        match self.syntax.as_deref() {
            Some("editions") => self.edition.unwrap_or(EDITION_2023),
            Some("proto3") => EDITION_PROTO3,
            _ => EDITION_PROTO2,
        }
    }

    /// Whether a message of the file has a proto3 `optional` field.
    pub fn has_proto3_optional(&self) -> bool {
        self.message_type
            .iter()
            .any(MessageType::has_proto3_optional)
    }
}

impl MessageType {
    fn has_proto3_optional(&self) -> bool {
        self.field.iter().any(Field::proto3_optional)
            || self.nested_type.iter().any(Self::has_proto3_optional)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_proto3_optional_fields_and_the_edition() {
        let file = File {
            message_type: vec![MessageType {
                nested_type: vec![MessageType {
                    field: vec![Field {
                        proto3_optional: Some(true),
                    }],
                    ..MessageType::default()
                }],
                ..MessageType::default()
            }],
            syntax: Some("proto3".to_owned()),
            ..File::default()
        };
        assert!(file.has_proto3_optional());
        assert_eq!(file.effective_edition(), EDITION_PROTO3);
        let editions = File {
            syntax: Some("editions".to_owned()),
            edition: Some(1001),
            ..File::default()
        };
        assert_eq!(editions.effective_edition(), 1001);
        assert!(!File::default().has_proto3_optional());
        assert_eq!(File::default().effective_edition(), EDITION_PROTO2);
    }
}
