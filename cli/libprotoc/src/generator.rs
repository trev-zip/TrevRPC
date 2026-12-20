//! What protoc does around a code generator: the request it sends, and its checks of what the
//! generator declares it supports; and protoc's built-in generators that libprotoc runs in-process.

use prost::Message;

use crate::descriptor::{EDITION_2023, EDITION_PROTO3};
use crate::files::{FileSet, Imports, encode};
use crate::{Version, can_skip_edition_check, edition_name, ffi, version};

/// One of protoc's built-in generators, which libprotoc runs in-process, as protoc runs it.
/// protobuf installs the headers of Java's alone: the others need protoc itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Generator {
    /// protoc's `java`, which `--java_out` runs: protobuf-java's messages, and with the `lite`
    /// option protobuf-javalite's.
    Java,
}

impl Generator {
    /// Every built-in generator libprotoc runs.
    pub const ALL: [Self; 1] = [Self::Java];

    /// Its name, as protoc's `--<name>_out` takes it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Java => "java",
        }
    }

    /// The built-in generator named `name`, such as `java`.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|generator| generator.name() == name)
    }

    /// The version of the runtime that the code it generates is for, as the code says it: for Java,
    /// protobuf-java's (and protobuf-javalite's), such as `4.36.2`. A runtime older than it may
    /// refuse the code or lack what it uses.
    #[must_use]
    pub fn runtime_version(self) -> String {
        match self {
            Self::Java => ffi::java_version(),
        }
    }

    /// What it supports, as a plugin's response would declare it.
    #[must_use]
    pub fn support(self) -> Support {
        ffi::generator_support(self.id()).unwrap_or_default()
    }

    /// Its id in `src/compile.cc`.
    const fn id(self) -> std::ffi::c_int {
        match self {
            Self::Java => 0,
        }
    }
}

/// A file that a built-in generator wrote, as a plugin's response lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeneratedFile {
    /// Its path, relative to the output directory.
    pub name: String,
    /// The insertion point it goes into, in a file of that name a generator before it wrote, or
    /// `None` for a whole file.
    pub insertion_point: Option<String>,
    pub content: Vec<u8>,
}

/// `CodeGeneratorResponse.Feature.FEATURE_PROTO3_OPTIONAL`.
pub const PROTO3_OPTIONAL: u64 = 1;
/// `CodeGeneratorResponse.Feature.FEATURE_SUPPORTS_EDITIONS`.
pub const SUPPORTS_EDITIONS: u64 = 2;

/// What a generator declares in its `CodeGeneratorResponse`: `supported_features`, and the
/// editions it supports when it supports any.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Support {
    pub features: u64,
    pub minimum_edition: i32,
    pub maximum_edition: i32,
}

/// A `CodeGeneratorRequest` whose files stay encoded.
#[derive(Clone, PartialEq, Message)]
struct EncodedRequest {
    #[prost(string, repeated, tag = "1")]
    file_to_generate: Vec<String>,
    #[prost(string, optional, tag = "2")]
    parameter: Option<String>,
    #[prost(message, optional, tag = "3")]
    compiler_version: Option<EncodedVersion>,
    #[prost(bytes = "vec", repeated, tag = "15")]
    proto_file: Vec<Vec<u8>>,
    #[prost(bytes = "vec", repeated, tag = "17")]
    source_file_descriptors: Vec<Vec<u8>>,
}

/// A `google.protobuf.compiler.Version`.
#[derive(Clone, PartialEq, Message)]
struct EncodedVersion {
    #[prost(int32, optional, tag = "1")]
    major: Option<i32>,
    #[prost(int32, optional, tag = "2")]
    minor: Option<i32>,
    #[prost(int32, optional, tag = "3")]
    patch: Option<i32>,
    #[prost(string, optional, tag = "4")]
    suffix: Option<String>,
}

impl From<Version> for EncodedVersion {
    fn from(version: Version) -> Self {
        Self {
            major: Some(version.major),
            minor: Some(version.minor),
            patch: Some(version.patch),
            suffix: Some(version.suffix),
        }
    }
}

impl FileSet {
    /// The encoded `CodeGeneratorRequest` that protoc sends a generator to generate `files`, as
    /// its `CommandLineInterface::CreateCodeGeneratorRequest` builds it: the files to generate and
    /// every file they import, for options too, each after its imports; the files to generate
    /// without their source-retention options, which `source_file_descriptors` keeps; JSON names,
    /// source info, and libprotoc's version.
    pub fn code_generator_request<S: AsRef<str>>(
        &self,
        files: &[S],
        parameter: Option<&str>,
    ) -> Vec<u8> {
        let generated = |name: &str| files.iter().any(|file| file.as_ref() == name);
        let closure = self.closure(files, Imports::WithOptionImports);
        EncodedRequest {
            file_to_generate: files.iter().map(|file| file.as_ref().to_owned()).collect(),
            parameter: parameter.map(str::to_owned),
            compiler_version: Some(version().into()),
            proto_file: closure
                .iter()
                .map(|file| {
                    if generated(&file.name) {
                        file.stripped.clone()
                    } else {
                        file.retained.clone()
                    }
                })
                .collect(),
            source_file_descriptors: closure
                .iter()
                .filter(|file| generated(&file.name))
                .map(|file| file.retained.clone())
                .collect(),
        }
        .encode_to_vec()
    }

    /// Runs the built-in `generator` on `files`, with `parameter`, as protoc runs it on the files
    /// it parsed: they and the files they import, for options too, as declared (see [`File`]),
    /// with the feature defaults of the generator's own features. The files it doesn't support
    /// fail it first, as protoc checks them.
    ///
    /// [`File`]: crate::File
    ///
    /// # Errors
    ///
    /// protoc's message for a file the generator doesn't support, or the generator's error.
    pub fn generate<S: AsRef<str>>(
        &self,
        generator: Generator,
        files: &[S],
        parameter: Option<&str>,
    ) -> Result<Vec<GeneratedFile>, String> {
        self.check_support(generator.name(), generator.support(), files)?;
        let set = encode(
            self.closure(files, Imports::WithOptionImports)
                .into_iter()
                .map(|file| &file.declared),
        );
        let names: Vec<&str> = files.iter().map(AsRef::as_ref).collect();
        ffi::generate(generator.id(), &set, &names, parameter.unwrap_or_default())
    }

    /// Fails as protoc fails a generator, named `generator` in the error, whose response declares
    /// `support`, when one of `files` needs more: proto3 optional fields, or an edition outside its
    /// range (protoc's `EnforceProto3OptionalSupport` and `EnforceEditionsSupport`).
    ///
    /// # Errors
    ///
    /// protoc's message for the first file the generator doesn't support.
    pub fn check_support<S: AsRef<str>>(
        &self,
        generator: &str,
        support: Support,
        files: &[S],
    ) -> Result<(), String> {
        for file in files.iter().filter_map(|file| self.file(file.as_ref())) {
            let name = &file.name;
            let edition = file.descriptor.effective_edition();
            if support.features & PROTO3_OPTIONAL == 0
                && edition == EDITION_PROTO3
                && file.descriptor.has_proto3_optional()
            {
                return Err(format!(
                    "{name}: is a proto3 file that contains optional fields, but code generator \
                     {generator} hasn't been updated to support optional fields in proto3. Please \
                     ask the owner of this code generator to support proto3 optional."
                ));
            }
            if edition < EDITION_2023 || can_skip_edition_check(name) {
                continue;
            }
            if support.features & SUPPORTS_EDITIONS == 0 {
                return Err(format!(
                    "{name}: is an editions file, but code generator {generator} hasn't been \
                     updated to support editions yet. Please ask the owner of this code generator \
                     to add support or switch back to proto2/proto3."
                ));
            }
            if edition < support.minimum_edition {
                return Err(format!(
                    "{name}: is a file using edition {}, which isn't supported by code generator \
                     {generator}. Please upgrade your file to at least edition {}.",
                    edition_name(edition),
                    edition_name(support.minimum_edition)
                ));
            }
            if edition > support.maximum_edition {
                return Err(format!(
                    "{name}: is a file using edition {}, which isn't supported by code generator \
                     {generator}. Please ask the owner of this code generator to add support or \
                     switch back to a maximum of edition {}.",
                    edition_name(edition),
                    edition_name(support.maximum_edition)
                ));
            }
        }
        Ok(())
    }
}
