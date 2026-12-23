"""Packs executables into the wheels of one PyPI project, one for each platform.

Usage: wheels.py OUT_DIR MANIFEST, where MANIFEST is the JSON file that default.nix writes. A build
backend can't make these: it builds one wheel, for the platform it runs on.
"""

import base64
import csv
import hashlib
import io
import json
import sys
import zipfile
from pathlib import Path

NAME = "trevrpc-cli"


def metadata(manifest: dict) -> str:
    """The project's core metadata, whose body is its README."""
    homepage = manifest["homepage"]
    fields = [
        ("Metadata-Version", "2.4"),
        ("Name", NAME),
        ("Version", manifest["version"]),
        ("Summary", manifest["description"]),
        ("Description-Content-Type", "text/markdown"),
        ("Keywords", "rpc,quic,protobuf,protoc,code generation"),
        ("License-Expression", manifest["license"]),
        *(("License-File", name) for name in manifest["licenses"]),
        ("Classifier", "Development Status :: 3 - Alpha"),
        ("Classifier", "Environment :: Console"),
        ("Classifier", "Intended Audience :: Developers"),
        ("Classifier", "Programming Language :: Rust"),
        ("Classifier", "Topic :: Software Development :: Code Generators"),
        ("Project-URL", f"Homepage, {homepage}"),
        ("Project-URL", f"Documentation, {homepage}/src/branch/main/cli"),
        ("Project-URL", f"Repository, {homepage}"),
        ("Project-URL", f"Issues, {homepage}/issues"),
        ("Project-URL", f"Changelog, {homepage}/releases"),
    ]
    header = "".join(f"{key}: {value}\n" for key, value in fields)
    return f"{header}\n{Path(manifest['readme']).read_text()}"


def write_wheel(out: Path, manifest: dict, executable: Path, tags: list[str]) -> None:
    """Writes the wheel that installs `executable` as a script on the platforms of `tags`."""
    distribution = f"{NAME.replace('-', '_')}-{manifest['version']}"
    info = f"{distribution}.dist-info"
    wheel_tags = "".join(f"Tag: py3-none-{tag}\n" for tag in tags)
    script = f"{distribution}.data/scripts/{executable.name}"
    files = {
        script: executable.read_bytes(),
        f"{info}/METADATA": metadata(manifest).encode(),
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

    wheel_name = f"{distribution}-py3-none-{'.'.join(sorted(tags))}.whl"
    with zipfile.ZipFile(out / wheel_name, "w") as wheel:
        for name, data in files.items():
            # The same date in every build, the first that zip files can hold.
            member = zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0))
            member.external_attr = (0o100755 if name == script else 0o100644) << 16
            wheel.writestr(member, data, zipfile.ZIP_DEFLATED, 9)


def main() -> None:
    """Writes every wheel of the manifest."""
    out, manifest_path = sys.argv[1:]
    manifest = json.loads(Path(manifest_path).read_text())
    for wheel in manifest["wheels"]:
        write_wheel(Path(out), manifest, Path(wheel["executable"]), wheel["tags"])


if __name__ == "__main__":
    main()
