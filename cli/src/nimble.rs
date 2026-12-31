//! Packages that Nimble installs from their Git repositories, with the generators they build, as
//! `protoc-gen-trevrpc-nim` comes with the Nim runtime. A project that depends on such a package, and
//! that `nimble setup` has written `nimble.paths` for, runs the generator of the version it depends
//! on, from that version's directory. Others run the one Nimble links to in its own `bin`, which is
//! the one it installed last.

use std::fs;
use std::path::{Path, PathBuf};

use crate::cachebuild;
use crate::project;
use crate::version::Version;

/// The file that `nimble setup` writes for Nim: the directories of the packages a project depends on,
/// as a `--path` each.
pub const PATHS: &str = "nimble.paths";

/// A Nimble package.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Package {
    /// Its name, which its `.nimble` file gives, and which its directories are named after.
    pub name: &'static str,
    /// Its repository, which Nimble installs it from, as it isn't in Nimble's list of packages.
    pub repository: &'static str,
}

/// The Nim runtime, with `protoc-gen-trevrpc-nim`.
pub const TREVRPC: Package = Package {
    name: "trevrpc",
    repository: "https://trev.zip/llc/trevrpc-nim",
};
/// The messages' runtime, with `protoc-gen-nim`.
pub const PROTOBUF_NIM: Package = Package {
    name: "protobuf_nim",
    repository: "https://trev.zip/llc/protobuf-nim",
};

/// The directory that Nimble installs `package` into, `<name>-<version>-<checksum>`, which `path` is
/// or is in, and its version.
pub fn installed<'a>(path: &'a Path, package: &str) -> Option<(&'a Path, &'a str)> {
    path.ancestors().find_map(|dir| {
        let (version, checksum) = dir
            .file_name()?
            .to_str()?
            .strip_prefix(package)?
            .strip_prefix('-')?
            .rsplit_once('-')?;
        let sha1 = checksum.len() == 40 && checksum.bytes().all(|byte| byte.is_ascii_hexdigit());
        sha1.then_some((dir, version))
    })
}

/// The directories that the `nimble.paths` at `file` names.
pub fn paths(file: &Path) -> Vec<PathBuf> {
    fs::read_to_string(file)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| line.trim().strip_prefix("--path:\"")?.strip_suffix('"'))
        // Nim's escapes, of which the paths of Windows have this one.
        .map(|path| PathBuf::from(path.replace("\\\\", "\\")))
        .collect()
}

/// The program `executable` of `package` at the version that the project holding `dir` depends on, by
/// its `nimble.paths`, unless that isn't `version`, when one is given.
pub fn find(
    dir: &Path,
    package: Package,
    executable: &str,
    version: Option<&Version>,
) -> Option<PathBuf> {
    let file = project::nearest(dir, PATHS)?.join(PATHS);
    paths(&file).iter().find_map(|path| {
        let (dir, found) = installed(path, package.name)?;
        if version.is_some_and(|version| version.as_str() != found) {
            return None;
        }
        let program = dir.join(cachebuild::executable(executable));
        program.is_file().then_some(program)
    })
}

/// An environment variable that isn't empty.
fn set(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// The directory that the user chose for Nimble's packages, if any.
fn chosen() -> Option<PathBuf> {
    set("NIMBLE_DIR")
}

/// The directory where Nimble links to the programs of the packages that [`install`] has it install:
/// `bin` in its own, which is `NIMBLE_DIR`, or else `~/.nimble`.
pub fn bin() -> Option<PathBuf> {
    let dir = chosen().or_else(|| {
        let home = set("HOME").or_else(|| set("USERPROFILE"))?;
        Some(home.join(".nimble"))
    })?;
    Some(dir.join("bin"))
}

/// The arguments that have Nimble build a package and link to its programs in [`bin`], before those
/// that say which one. Without `--global`, Nimble installs what the project of the current directory
/// needs, which may be another version, and links to none that is installed already. With it, Nimble
/// ignores `NIMBLE_DIR`, and has to be told.
pub fn install() -> Vec<String> {
    let mut args = vec!["install".to_owned(), "--global".to_owned()];
    args.extend(chosen().map(|dir| format!("--nimbleDir:{}", dir.display())));
    args
}

/// The program that `path`, in Nimble's [`bin`], runs, in its package's directory. Nimble links to it,
/// and on Windows writes a script that runs it instead, `<name>.cmd`:
/// `@"%~dp0\..\pkgs2\protobuf_nim-0.3.0-<checksum>\protoc-gen-nim.exe" %*`.
pub fn linked(path: &Path) -> Option<PathBuf> {
    let script = path
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("cmd"));
    if !script {
        return fs::canonicalize(path).ok();
    }
    let source = fs::read_to_string(path).ok()?;
    let program = source
        .lines()
        .find_map(|line| line.trim_start().strip_prefix("@\"")?.split_once('"'))?
        .0;
    // %~dp0 is the script's directory. Nimble names a program on another drive by its whole path.
    let program = match program.strip_prefix("%~dp0") {
        Some(relative) => {
            let parts = relative.split('\\').filter(|part| !part.is_empty());
            path.parent()?.join(parts.collect::<PathBuf>())
        }
        None => PathBuf::from(program),
    };
    fs::canonicalize(program).ok()
}

/// A line of Nim without its comment. A `#` in quotes starts none: `"chronos#head"`.
fn code(line: &str) -> &str {
    let mut quoted = false;
    let comment = line.find(|c: char| {
        quoted ^= c == '"';
        c == '#' && !quoted
    });
    line.get(..comment.unwrap_or(line.len()))
        .unwrap_or_default()
        .trim()
}

/// Whether a `.nimble` file requires `package`, by its name or its repository:
/// `requires "https://trev.zip/llc/trevrpc-nim >= 1.14.1"`.
pub fn requires(source: &str, package: Package) -> bool {
    let repository = package
        .repository
        .rsplit('/')
        .next()
        .unwrap_or(package.repository);
    // Whether the line before goes on in this one, as a list of requirements can.
    let mut open = false;
    source
        .lines()
        .map(code)
        .filter(|line| {
            let requirement =
                open || line.starts_with("requires") || line.starts_with("taskRequires");
            open = requirement && (line.is_empty() || line.ends_with([',', '(']));
            requirement
        })
        // Every other part is in quotes.
        .flat_map(|line| line.split('"').skip(1).step_by(2))
        .any(|requirement| {
            let end = requirement
                .find(|c: char| {
                    c.is_whitespace() || matches!(c, '<' | '>' | '=' | '^' | '~' | '@' | '#')
                })
                .unwrap_or(requirement.len());
            let name = requirement.get(..end).unwrap_or_default();
            match name.rsplit_once('/') {
                Some((_, last)) => last.strip_suffix(".git").unwrap_or(last) == repository,
                None => name == package.name,
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    const CHECKSUM: &str = "c54adaf32e4c5bc602f8794261eec8a5905f8c11";

    #[test]
    fn a_packages_directory_gives_its_version() {
        let dir = format!("/home/me/.nimble/pkgs2/trevrpc-1.14.1-{CHECKSUM}");
        let dir = Path::new(&dir);
        assert_eq!(installed(dir, "trevrpc"), Some((dir, "1.14.1")));
        // Nimble keeps srcDir for the packages in a project's own nimbledeps.
        assert_eq!(
            installed(&dir.join("src"), "trevrpc"),
            Some((dir, "1.14.1"))
        );
        for (path, package) in [
            (dir.to_str().unwrap(), "rpc"),
            ("/src/trevrpc-nim", "trevrpc"),
            ("/src/trevrpc-1.14.1-dev", "trevrpc"),
        ] {
            assert_eq!(installed(Path::new(path), package), None, "{path}");
        }
        let other = format!("/pkgs2/trevrpc_extra-1.0.0-{CHECKSUM}");
        assert_eq!(installed(Path::new(&other), "trevrpc"), None);
    }

    #[test]
    fn a_project_runs_the_generator_of_the_version_it_depends_on() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        let gen_dir = repo.join("src/gen");
        fs::create_dir_all(repo.join(".git")).unwrap();
        let package = temp.path().join(format!("pkgs2/trevrpc-1.14.1-{CHECKSUM}"));
        fs::create_dir_all(&package).unwrap();
        let find = |version: Option<&str>| {
            let version = version.map(|version| Version::parse(version).unwrap());
            super::find(&gen_dir, TREVRPC, "protoc-gen-x", version.as_ref())
        };
        assert_eq!(find(None), None);
        fs::write(
            repo.join(PATHS),
            format!(
                "--noNimblePath\n--path:\"/pkgs2/chronos-4.6.0-{CHECKSUM}\"\n--path:\"{}\"\n",
                package.display()
            ),
        )
        .unwrap();
        // One from before it came with the generator.
        assert_eq!(find(None), None);
        let program = package.join(cachebuild::executable("protoc-gen-x"));
        fs::write(&program, "").unwrap();
        assert_eq!(find(None), Some(program.clone()));
        assert_eq!(find(Some("1.14.1")), Some(program));
        assert_eq!(find(Some("1.15.0")), None);
    }

    #[test]
    fn a_nimble_file_requires_a_package_by_its_name_or_repository() {
        for source in [
            "requires \"https://trev.zip/llc/trevrpc-nim\"\n",
            "requires \"https://trev.zip/llc/trevrpc-nim.git >= 1.14.1\"",
            "requires \"nim >= 2.2.0\", \"https://trev.zip/llc/trevrpc-nim@#head\"",
            "requires(\n  \"nim\",\n  \"trevrpc >= 1.14.1\",\n)",
            "requires \"trevrpc\"",
            "requires \"nim\", # the compiler\n\n  \"trevrpc\"",
            "requires \"chronos#head\", \"https://trev.zip/llc/trevrpc-nim\"",
            "requires \"chronos#head\",\n  \"trevrpc\"",
            "requires \"trevrpc#head\"",
            "requires \"https://trev.zip/llc/trevrpc-nim#0123abc\"",
        ] {
            assert!(requires(source, TREVRPC), "{source}");
        }
        for source in [
            "",
            "requires \"nim >= 2.2.0\"",
            "# requires \"trevrpc\"",
            "requires \"chronos#head\" # \"trevrpc\"",
            "description = \"trevrpc\"\nrequires \"nim\"\nbin = @[\"trevrpc\"]",
            "requires \"trevrpc_extra >= 1.0\"",
            "requires \"https://trev.zip/llc/protobuf-nim\"",
        ] {
            assert!(!requires(source, TREVRPC), "{source}");
        }
        assert!(requires(
            "requires \"https://trev.zip/llc/protobuf-nim >= 0.4.0 & < 0.5.0\"",
            PROTOBUF_NIM
        ));
    }
}
