"""Adds the crates that Rust's standard library depends on to a vendor directory, from the source
release of rustc, which has them and the library's lock file."""

import io
import sys
import tarfile
import tomllib
from pathlib import Path


def main(release: str, vendor: Path) -> None:
    crates: set[str] = set()
    with tarfile.open(release) as archive:
        for member in archive:
            if member.name.endswith("/library/Cargo.lock") and member.name.count("/") == 2:
                lock = archive.extractfile(member)
                assert isinstance(lock, io.BufferedReader)
                packages = tomllib.loads(lock.read().decode())["package"]
                crates = {f"{p['name']}-{p['version']}" for p in packages if "source" in p}
                break
        missing = {crate for crate in crates if not (vendor / crate).exists()}
        found: set[str] = set()
        for member in archive.getmembers():
            _, _, path = member.name.partition("/vendor/")
            crate = path.partition("/")[0]
            if crate in missing and member.name.count("/") > 2:
                found.add(crate)
                member.name = path
                archive.extract(member, vendor, filter="data")
    if not crates or found != missing:
        sys.exit(f"the release lacks {sorted(missing - found) or 'a lock file'}")


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
