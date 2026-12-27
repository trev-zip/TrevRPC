"""Packs binaries into the wheels of one PyPI project, one for each platform.

Usage: wheels.py OUT_DIR MANIFEST, where MANIFEST is a JSON file that Nix writes. A build backend
can't make these: it builds one wheel, for the platform it runs on.

The manifest has the project's `name`, `version`, `license` and `licenses` (files by name), and
`wheels`, each with its `tags` and `files`: the binaries, by their path in the wheel. The rest of a
wheel is either a script's, whose metadata the manifest's `description`, `keywords`, `classifiers`,
`readme` and `urls` make, or that of `base`, a wheel without the binaries.
"""

import base64
import csv
import hashlib
import io
import json
import sys
import zipfile
from pathlib import Path


def metadata(manifest: dict) -> str:
    """The project's core metadata, whose body is its README."""
    fields = [
        ("Metadata-Version", "2.4"),
        ("Name", manifest["name"]),
        ("Version", manifest["version"]),
        ("Summary", manifest["description"]),
        ("Description-Content-Type", "text/markdown"),
        ("Keywords", manifest["keywords"]),
        ("License-Expression", manifest["license"]),
        *(("License-File", name) for name in manifest["licenses"]),
        *(("Classifier", classifier) for classifier in manifest["classifiers"]),
        *(("Project-URL", f"{name}, {url}") for name, url in manifest["urls"].items()),
    ]
    header = "".join(f"{key}: {value}\n" for key, value in fields)
    return f"{header}\n{Path(manifest['readme']).read_text()}"


def relicensed(text: str, manifest: dict) -> str:
    """The metadata of the base wheel, with the license of what the binaries add."""
    header, body = text.split("\n\n", 1)
    lines = [line for line in header.split("\n") if not line.startswith("License")]
    lines.append(f"License-Expression: {manifest['license']}")
    lines += [f"License-File: {name}" for name in manifest["licenses"]]
    return "\n".join(lines) + "\n\n" + body


def base_files(manifest: dict, info: str) -> dict[str, bytes]:
    """The files of a wheel that aren't the binaries, WHEEL and RECORD."""
    if "base" not in manifest:
        return {f"{info}/METADATA": metadata(manifest).encode()}
    with zipfile.ZipFile(manifest["base"]) as wheel:
        files = {name: wheel.read(name) for name in wheel.namelist() if not name.endswith("/")}
    del files[f"{info}/RECORD"], files[f"{info}/WHEEL"]
    text = files[f"{info}/METADATA"].decode()
    files[f"{info}/METADATA"] = relicensed(text, manifest).encode()
    return files


def write_wheel(out: Path, manifest: dict, tags: list[str], binaries: dict[str, str]) -> None:
    """Writes the wheel with `binaries`, paths by their name in it, for `tags`, which differ in
    their platform alone."""
    distribution = f"{manifest['name'].replace('-', '_')}-{manifest['version']}"
    info = f"{distribution}.dist-info"
    wheel_tags = "".join(f"Tag: {tag}\n" for tag in tags)
    files = {
        **base_files(manifest, info),
        **{name: Path(path).read_bytes() for name, path in binaries.items()},
        f"{info}/WHEEL": (
            f"Wheel-Version: 1.0\nGenerator: trevrpc\nRoot-Is-Purelib: false\n{wheel_tags}"
        ).encode(),
        **{
            f"{info}/licenses/{name}": Path(path).read_bytes()
            for name, path in manifest["licenses"].items()
        },
    }

    # RECORD lists every file with its digest and size, and itself without them.
    record_name = f"{info}/RECORD"
    record = io.StringIO()
    rows = csv.writer(record, lineterminator="\n")
    for name, data in files.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
        rows.writerow([name, f"sha256={digest}", len(data)])
    rows.writerow([record_name, "", ""])
    files[record_name] = record.getvalue().encode()

    python, abi, _ = tags[0].split("-")
    platforms = ".".join(sorted(tag.split("-")[2] for tag in tags))
    with zipfile.ZipFile(out / f"{distribution}-{python}-{abi}-{platforms}.whl", "w") as wheel:
        for name, data in files.items():
            # The same date in every build, the first that zip files can hold.
            member = zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0))
            member.external_attr = (0o100755 if name in binaries else 0o100644) << 16
            wheel.writestr(member, data, zipfile.ZIP_DEFLATED, 9)


def main() -> None:
    """Writes every wheel of the manifest."""
    out, manifest_path = sys.argv[1:]
    manifest = json.loads(Path(manifest_path).read_text())
    for wheel in manifest["wheels"]:
        write_wheel(Path(out), manifest, wheel["tags"], wheel["files"])


if __name__ == "__main__":
    main()
