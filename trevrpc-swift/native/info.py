"""Prints the info.json of TrevRPCNative.artifactbundle, for a version and the triples it has."""

import json
import sys


def main(version: str, triples: list[str]) -> None:
    variants = [
        {
            "path": f"{triple}/libtrevrpc_swift.a",
            "supportedTriples": [triple],
            "staticLibraryMetadata": {
                "headerPaths": ["include"],
                "moduleMapPath": "include/module.modulemap",
            },
        }
        for triple in triples
    ]
    artifact = {"type": "staticLibrary", "version": version, "variants": variants}
    manifest = {"schemaVersion": "1.0", "artifacts": {"TrevRPCNative": artifact}}
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2:])
