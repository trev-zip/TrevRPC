# The Swift programs, as targets of the runtime's package, whose dependencies are built.
{
  trevrpc-swift,
  sources,
  bindings,
}:
trevrpc-swift.overrideAttrs {
  name = "trevrpc-examples-swift";

  buildPhase = ''
    runHook preBuild

    for example in ${toString sources.names}; do
      mkdir -p Examples/$example
      cp ${sources}/$example/client.swift Examples/$example/main.swift
      cp ${bindings}/swift/$example.*.swift Examples/$example/
      cat >> Package.swift <<EOF
    package.targets.append(
        .executableTarget(
            name: "$example-client",
            dependencies: ["TrevRPC", .product(name: "SwiftProtobuf", package: "swift-protobuf")],
            path: "Examples/$example"
        )
    )
    package.products.append(.executable(name: "$example-client", targets: ["$example-client"]))
    EOF
    done

    flags=()
    concatTo flags swiftpmFlags swiftpmFlagsArray
    mkdir -p "$out/bin"
    for example in ${toString sources.names}; do
      TERM=dumb swift build --disable-sandbox -c release -j "$NIX_BUILD_CORES" "''${flags[@]}" \
        --product $example-client
      install -m755 "$(swiftpmBinPath)/$example-client" "$out/bin/"
    done

    runHook postBuild
  '';
  installPhase = "true";
  doInstallCheck = false;
}
