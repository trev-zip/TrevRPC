# trevrpc's wheels for PyPI, one for each platform that trevrpc-py-native is cross-built for. The
# package's own build makes a wheel without the runtime, and this adds it. flake-release publishes a
# package's source, so the wheels are the source here, and the installed one is only tested.
{
  lib,
  stdenvNoCC,
  callPackage,
  runCommand,
  writeText,
  patchelf,
  python314,
  uv,
  licenseFile,
  trevrpc-py,
  # Has the build for each platform, by triple.
  trevrpc-py-native,
  # Whether to make the wheels of the platforms that the runtime is cross-built for, as a release does.
  cross ? true,
}:
let
  inherit (trevrpc-py) version;

  # The Linux modules need glibc 2.34 or any musl from 1.2 on, and the Windows one what Windows 10
  # has. All are on Python's stable ABI, from 3.14 on.
  targets = [
    {
      native = trevrpc-py-native;
      platform = "manylinux_2_34_x86_64";
    }
  ]
  ++ lib.optionals cross [
    {
      native = trevrpc-py-native.aarch64-unknown-linux-gnu;
      platform = "manylinux_2_34_aarch64";
    }
    {
      native = trevrpc-py-native.x86_64-unknown-linux-musl;
      platform = "musllinux_1_2_x86_64";
    }
    {
      native = trevrpc-py-native.aarch64-unknown-linux-musl;
      platform = "musllinux_1_2_aarch64";
    }
    {
      native = trevrpc-py-native.x86_64-w64-mingw32;
      platform = "win_amd64";
    }
    {
      native = trevrpc-py-native.arm64-apple-darwin;
      platform =
        "macosx_"
        +
          builtins.replaceStrings [ "." ] [ "_" ]
            trevrpc-py-native.arm64-apple-darwin.stdenv.hostPlatform.darwinMinVersion
        + "_arm64";
    }
  ];

  # The newest glibc symbols a manylinux_2_34 module may need.
  glibc = "2.34";

  # The runtime as other systems load it: without the paths of Nix's libraries.
  modules = runCommand "trevrpc-py-modules" { nativeBuildInputs = [ patchelf ]; } (
    ''
      mkdir "$out"
    ''
    + lib.concatMapStrings (target: ''
      mkdir "$out/${target.platform}"
      install -m644 ${target.native}/lib/_native.* "$out/${target.platform}/"
    '') targets
    + ''
      for module in "$out"/*linux*/_native.abi3.so; do
        chmod u+w "$module"
        patchelf --remove-rpath "$module"
        newest=$(grep -aoE 'GLIBC_[0-9]+(\.[0-9]+)+' "$module" | sort -uV | tail -n1 || true)
        if [ -n "$newest" ] && [ "$(printf 'GLIBC_${glibc}\n%s\n' "$newest" | sort -V | tail -n1)" != GLIBC_${glibc} ]; then
          echo "$module needs $newest, newer than its wheel says" >&2
          exit 1
        fi
        if patchelf --print-needed "$module" | grep -vxE 'lib(c|m|dl|rt|pthread|gcc_s)\.so(\.[0-9]+)?|ld-linux.*'; then
          echo "$module needs the libraries above, which its wheel's platforms may not have" >&2
          exit 1
        fi
      done
    ''
  );

  # The licenses of the wheels, TrevRPC's own included.
  thirdParty = callPackage ../../nix/licenses { } {
    name = "trevrpc-py-third-party-licenses";
    subject = "The runtime of the trevrpc wheels, trevrpc/_native, contains";
    package = trevrpc-py-native;
    manifestPath = "crates/trevrpc-pyo3/Cargo.toml";
    about = ./about.toml;
    expressions = [
      "MIT"
      "Apache-2.0"
      "BSD-2-Clause"
      "BSD-3-Clause"
      "CDLA-Permissive-2.0"
      "ISC"
      "Unicode-3.0"
      "ZPL-2.1"
      "Zlib"
    ];
  };

  # The wheel without the runtime, which only its files are taken from.
  pure =
    runCommand "trevrpc-py-pure"
      {
        nativeBuildInputs = [
          uv
          (python314.withPackages (ps: [ ps.uv-build ]))
        ];
      }
      ''
        export HOME="$TMPDIR" UV_NO_CACHE=1 UV_OFFLINE=1 UV_PYTHON_DOWNLOADS=never
        cp -R ${trevrpc-py.src} staged
        chmod -R u+w staged
        uv build --quiet --wheel --no-build-isolation --python "$(command -v python3)" \
          --out-dir "$out" staged
      '';
in
stdenvNoCC.mkDerivation {
  pname = "trevrpc-py-wheels";
  inherit version;

  src = runCommand "trevrpc-py-wheels" { nativeBuildInputs = [ python314 ]; } ''
    mkdir "$out"
    python3 -I ${../../nix/wheels.py} "$out" ${
      writeText "wheels.json" (
        builtins.toJSON {
          name = "trevrpc";
          inherit version;
          base = "${pure}/trevrpc-${version}-py3-none-any.whl";
          license = thirdParty.expression;
          licenses = {
            LICENSE = licenseFile;
            THIRD-PARTY-LICENSES = thirdParty;
          };
          wheels = map (target: {
            tags = [ "cp314-abi3-${target.platform}" ];
            files =
              let
                module = if target.platform == "win_amd64" then "_native.pyd" else "_native.abi3.so";
              in
              {
                "trevrpc/${module}" = "${modules}/${target.platform}/${module}";
              };
          }) targets;
        }
      )
    }
  '';

  # The trevrpc-py-wheels check makes the wheel of the platform it runs on.
  passthru.packageCheck = !cross;

  dontConfigure = true;
  dontBuild = true;
  # Empty, so that the release has no archive of it.
  installPhase = ''
    runHook preInstall
    mkdir -p "$out"
    runHook postInstall
  '';

  # The wheel for this platform installs and loads its runtime, in trevrpc-py's environment for the
  # dependencies.
  doInstallCheck = true;
  nativeInstallCheckInputs = [
    python314
    python314.pkgs.twine
  ];
  installCheckPhase = ''
    runHook preInstallCheck
    export HOME=$(mktemp -d)
    twine check --strict "$src"/*.whl
    test "$(ls "$src" | wc -l)" = ${toString (lib.length targets)}
    python3 -m venv "$TMPDIR/venv"
    "$TMPDIR/venv/bin/pip" install --no-index --no-deps "$src"/*manylinux*${stdenvNoCC.hostPlatform.parsed.cpu.name}.whl
    cd "$TMPDIR"
    PYTHONPATH="$TMPDIR/venv/lib/python3.14/site-packages:${trevrpc-py}/lib/python3.14/site-packages" \
      LD_LIBRARY_PATH=${stdenvNoCC.cc.cc.lib or ""}/lib \
      "$TMPDIR/venv/bin/python" -c '
    import trevrpc, trevrpc._native as native
    assert "venv" in native.__file__, native.__file__
    trevrpc.Channel("localhost:1")
    '
    runHook postInstallCheck
  '';

  meta = {
    description = "The PyPI wheels of trevrpc";
    # Without a source in the repository, only this says which tag they are released to.
    releaseNamespace = "trevrpc-py";
    homepage = "https://trev.zip/llc/TrevRPC";
    license = lib.licenses.mit;
    platforms = [ "x86_64-linux" ];
    sourceProvenance = [ lib.sourceTypes.fromSource ];
    maintainers = [ lib.maintainers.spotdemo4 ];
  };
}
