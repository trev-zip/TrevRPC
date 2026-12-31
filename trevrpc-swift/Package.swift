// swift-tools-version: 6.4
// The Swift TrevRPC client. TrevRPC is the API and the messages; TrevRPCNative, a static library
// built from trevrpc-rust, is everything between them and the network. protoc-gen-trevrpc-swift generates clients for the messages protoc-gen-swift generates, and the
// TrevRPCGenerator build plugin runs both on a target's protos as part of its build.

import PackageDescription

let swiftSettings: [SwiftSetting] = [
    .enableUpcomingFeature("ExistentialAny"),
    .enableUpcomingFeature("InternalImportsByDefault"),
    .enableUpcomingFeature("MemberImportVisibility"),
]

let package = Package(
    name: "trevrpc-swift",
    // The platforms that TrevRPCNative is built for, from the releases that have Synchronization.
    platforms: [.macOS(.v15), .iOS(.v18), .tvOS(.v18), .visionOS(.v2)],
    products: [
        .library(name: "TrevRPC", targets: ["TrevRPC"]),
        .library(name: "TrevRPCProtoValidate", targets: ["TrevRPCProtoValidate"]),
        .executable(name: "protoc-gen-trevrpc-swift", targets: ["protoc-gen-trevrpc-swift"]),
        .executable(name: "trevrpc-interop-swift", targets: ["TrevRPCInterop"]),
        .plugin(name: "TrevRPCGenerator", targets: ["TrevRPCGenerator"]),
    ],
    dependencies: [
        .package(url: "https://github.com/apple/swift-protobuf", from: "1.44.0"),
        // protovalidate for TrevRPCProtoValidate; pre-1.0, so within a minor version.
        .package(url: "https://trev.zip/llc/protovalidate-swift", .upToNextMinor(from: "0.1.3")),
    ],
    targets: [
        .target(
            name: "TrevRPC",
            dependencies: [
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
                "TrevRPCNative",
            ],
            swiftSettings: swiftSettings,
            linkerSettings: [
                .linkedLibrary("m", .when(platforms: [.linux])),
                .linkedFramework("CoreFoundation", .when(platforms: [.macOS, .iOS, .tvOS, .visionOS])),
                .linkedFramework("Security", .when(platforms: [.macOS, .iOS, .tvOS, .visionOS])),
            ]
        ),
        // trevrpc-rust behind a C ABI, for every platform (see trevrpc-rust/crates/trevrpc-swift). In
        // the repository it is built from the checkout; a release names the bundle it published.
        .binaryTarget(name: "TrevRPCNative", path: "TrevRPCNative.artifactbundle"),
        // Request validation with protovalidate-swift, which checks requests against the
        // buf.validate rules of the descriptors protoc-gen-trevrpc-swift embeds.
        .target(
            name: "TrevRPCProtoValidate",
            dependencies: [
                "TrevRPC",
                .product(name: "ProtoValidate", package: "protovalidate-swift"),
            ],
            swiftSettings: swiftSettings
        ),
        .executableTarget(
            name: "protoc-gen-trevrpc-swift",
            dependencies: [
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
                .product(name: "SwiftProtobufPluginLibrary", package: "swift-protobuf"),
            ],
            swiftSettings: swiftSettings
        ),
        // protoc and protoc-gen-swift from swift-protobuf, which builds protoc from source too.
        .plugin(
            name: "TrevRPCGenerator",
            capability: .buildTool(),
            dependencies: [
                "protoc-gen-trevrpc-swift",
                .product(name: "protoc-gen-swift", package: "swift-protobuf"),
                .product(name: "protoc", package: "swift-protobuf"),
            ]
        ),
        .executableTarget(
            name: "TrevRPCInterop",
            dependencies: [
                "TrevRPC",
                "TrevRPCProtoValidate",
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
            ],
            path: "interop",
            exclude: ["generate.sh"],
            swiftSettings: swiftSettings
        ),
        .target(
            name: "TestSupport",
            path: "Tests/TestSupport",
            swiftSettings: swiftSettings
        ),
        .testTarget(
            name: "TrevRPCInteropTests",
            dependencies: [
                "TestSupport",
                "TrevRPCInterop",
                "TrevRPC",
            ],
            swiftSettings: swiftSettings
        ),
        // The plugin's helpers, such as the base64 of the descriptors it embeds, which TrevRPC decodes.
        .testTarget(
            name: "ProtocGenTrevRPCSwiftTests",
            dependencies: [
                "protoc-gen-trevrpc-swift",
                "TrevRPC",
            ],
            swiftSettings: swiftSettings
        ),
        // On the interop client's generated ValidatedEcho and ValidationBench methods.
        .testTarget(
            name: "TrevRPCProtoValidateTests",
            dependencies: [
                "TrevRPCInterop",
                "TrevRPC",
                "TrevRPCProtoValidate",
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
            ],
            swiftSettings: swiftSettings
        ),
        // Generated by the TrevRPCGenerator plugin from its protos/ as it builds.
        .testTarget(
            name: "TrevRPCGeneratorTests",
            dependencies: [
                "TrevRPC",
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
            ],
            swiftSettings: swiftSettings,
            plugins: ["TrevRPCGenerator"]
        ),
        .testTarget(
            name: "TrevRPCTests",
            dependencies: [
                "TestSupport",
                "TrevRPC",
                "TrevRPCNative",
                .product(name: "SwiftProtobuf", package: "swift-protobuf"),
            ],
            swiftSettings: swiftSettings
        ),
    ]
)
