# The Python client's checks, which the flake names trevrpc-py-<name>. The package runs the tests.
{
  callPackage,
  trev,
  protobuf,
  pyrefly,
  python314,
  self,
  stdenv,
  uv,
}:
let
  packages = self.packages.${stdenv.hostPlatform.system};

  # The locked dependencies of the runtime and of the plugin, for pyrefly and the generators.
  runtimeEnv = trev.libs.mkUvEnv {
    src = ./.;
    python = python314;
    groups = [ "dev" ];
  };
  pluginEnv = trev.libs.mkUvEnv {
    src = ./protoc-gen-trevrpc-py;
    python = python314;
    groups = [ "dev" ];
  };
in
{
  # Strict pyrefly over the runtime, its tests, the interop client and the plugin and its tests, with
  # the locked dependencies. The interop bindings are checked as the generated code users import.
  typecheck = {
    root = ./.;
    files = [
      ./pyproject.toml
      ./src
      ./tests
      ./interop
      ./protoc-gen-trevrpc-py/src
      ./protoc-gen-trevrpc-py/tests
    ];
    packages = [ pyrefly ];
    script = ''
      pyrefly check --min-severity warn --python-interpreter-path ${runtimeEnv}/bin/python
    '';
  };

  # The runtime's wheel for this platform, which installs and loads. The release makes those of the
  # platforms it is cross-built for too.
  wheels = callPackage ./wheels {
    inherit (packages) trevrpc-py trevrpc-py-native;
    cross = false;
    licenseFile = ../LICENSE;
  };

  # The plugin's distributions, which the release publishes to PyPI; the wheels check checks the
  # runtime's. flake-release does not publish what Nix builds: it copies the package's src and builds
  # the sdist and wheel there with uv. This builds the same tree the same way, offline with the
  # uv_build backend nixpkgs provides, so a file the package's fileset leaves out fails here instead of
  # in a release. PyPI's checks are twine's, and flake-release requires every artifact to carry the
  # release's version, which is the runtime's.
  release = {
    root = ./.;
    files = [ ./pyproject.toml ];
    packages = [
      uv
      (python314.withPackages (ps: [
        ps.uv-build
        ps.twine
      ]))
    ];
    script = ''
      export HOME="$TMPDIR" UV_NO_CACHE=1 UV_OFFLINE=1 UV_PYTHON_DOWNLOADS=never
      dist="$TMPDIR/dist"
      staged=$(mktemp -d)
      cp -R ${packages.trevrpc-py.protocGen.src}/. "$staged"
      chmod -R u+w "$staged"
      uv build --quiet --no-build-isolation --python "$(command -v python3)" --out-dir "$dist" "$staged"
      twine check --strict "$dist"/*.whl "$dist"/*.tar.gz

      version=${packages.trevrpc-py.version}
      for name in protoc_gen_trevrpc_py-$version-py3-none-any.whl \
        protoc_gen_trevrpc_py-$version.tar.gz; do
        [ -f "$dist/$name" ] || { echo "missing $name" >&2; ls "$dist" >&2; exit 1; }
      done
      for package in ${packages.trevrpc-py-wheels.version} ${packages.trevrpc-py-native.version}; do
        [ "$package" = "$version" ]
      done

      python3 -c '
      import sys, zipfile, tarfile
      plugin = zipfile.ZipFile(sys.argv[1]).namelist()
      assert any(n.endswith("entry_points.txt") for n in plugin), "the plugin wheel has no entry point"
      names = tarfile.open(sys.argv[2]).getnames()
      assert not any("/tests/" in n for n in names), "the sdist holds tests"
      ' "$dist/protoc_gen_trevrpc_py-$version-py3-none-any.whl" "$dist"/*.tar.gz
    '';
  };

  # The interop bindings are what interop/generate.sh generates from interop/proto with
  # protoc-gen-py and protoc-gen-trevrpc-py, the plugin's _options_pb.py its trevrpc/options_pb.py,
  # and the protovalidate tests' bindings what it generates from tests/proto.
  generated = {
    root = ../.;
    files = [
      ../interop/proto
      ../proto
      ./interop/generate.sh
      ./interop/gen
      ./tests/proto
      ./tests/gen
      ./protoc-gen-trevrpc-py/src/protoc_gen_trevrpc_py/_options_pb.py
    ];
    packages = [
      protobuf
      packages.trevrpc-py
      pluginEnv
    ];
    script = ''
      bash trevrpc-py/interop/generate.sh "$TMPDIR/gen" "$TMPDIR/tests-gen"
      diff -ru trevrpc-py/interop/gen "$TMPDIR/gen"
      diff -ru trevrpc-py/tests/gen "$TMPDIR/tests-gen"
      diff -u trevrpc-py/protoc-gen-trevrpc-py/src/protoc_gen_trevrpc_py/_options_pb.py \
        "$TMPDIR/gen/trevrpc/options_pb.py"
    '';
  };
}
