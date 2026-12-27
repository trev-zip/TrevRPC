"""Writes the licenses of what a released binary links statically.

Usage: licenses.py OUT SUBJECT EXPRESSION CRATES COMPONENTS, where SUBJECT starts the file, as "The
executables contain", CRATES is cargo-about's JSON, and COMPONENTS the JSON list of what isn't a
crate that default.nix writes. It fails when EXPRESSION,
the SPDX expression that the packages declare, doesn't name exactly the licenses of both.
"""

import json
import sys
from pathlib import Path

PREAMBLE = """\
{subject} the software below, under these licenses, besides TrevRPC's own
code, which is under the license in LICENSE. Those of one platform don't contain all of it.
"""
RULE = "=" * 80
LICENSE_FILES = ("LICEN", "UNLICENSE", "COPYING", "COPYRIGHT", "NOTICE", "AUTHORS")


def own_texts(crate: dict) -> list[str]:
    """The files with licenses and copyright notices that a crate comes with, in any directory."""
    directory = Path(crate["manifest_path"]).parent
    return [
        path.read_text()
        for path in sorted(directory.rglob("*"))
        if path.is_file() and path.name.upper().startswith(LICENSE_FILES)
    ]


def crate_texts(licenses: list[dict]) -> dict[str, list[str]]:
    """The names of the crates under each license text."""
    texts: dict[str, list[str]] = {}
    for license_ in licenses:
        for crate in (used["crate"] for used in license_["used_by"]):
            if crate["source"] is None:
                continue  # TrevRPC's own.
            name = f"{crate['name']} {crate['version']}"
            # cargo-about only has the text it matched, which may lack notices that other files of
            # the crate have. Without a source_path, it matched none, and has the license's standard
            # text, which lacks the crate's authors.
            matched = license_["text"]
            if not license_.get("source_path") and crate["authors"]:
                matched = f"By {', '.join(crate['authors'])}\n\n{matched}"
            found = [*own_texts(crate), matched]
            for text in found:
                names = texts.setdefault(text.strip(), [])
                if name not in names:
                    names.append(name)
    return texts


def main() -> None:
    """Checks the expression and writes the file."""
    out, subject, expression, crates_path, components_path = sys.argv[1:]
    licenses = json.loads(Path(crates_path).read_text())["licenses"]
    components = json.loads(Path(components_path).read_text())

    found = {license_["id"] for license_ in licenses}
    for component in components:
        found.update(component["licenses"])
    declared = set(expression.split(" AND "))
    if found != declared:
        sys.exit(
            f"the expression in the package's licenses lacks {sorted(found - declared)} and has "
            f"{sorted(declared - found)}, which nothing is under"
        )

    sections = [
        (component["name"], Path(component["file"]).read_text().strip()) for component in components
    ]
    sections += [
        (f"Rust crates: {', '.join(sorted(names))}", text)
        for text, names in crate_texts(licenses).items()
    ]
    with Path(out).open("w") as file:
        file.write(PREAMBLE.format(subject=subject))
        for title, text in sections:
            file.write(f"\n{RULE}\n{title}\n{RULE}\n\n{text}\n")


if __name__ == "__main__":
    main()
