# The Kotlin programs, compiled for a JVM, where the library for Android runs too, against the JARs
# that the Gradle build of the runtime locks.
{
  lib,
  runCommand,
  jdk25,
  kotlin,
  runtimeShell,
  stdenv,
  sources,
  bindings,
  trevrpc-kotlin,
  trevrpc-kotlin-native,
}:
let
  inherit (lib.importTOML ../../trevrpc-kotlin/gradle/libs.versions.toml) versions;
  maven = "${trevrpc-kotlin.mitmCache}/https/repo.maven.apache.org/maven2";
in
runCommand "trevrpc-examples-kotlin"
  {
    nativeBuildInputs = [
      jdk25
      kotlin
    ];
  }
  ''
    export HOME=$TMPDIR
    root=$out/lib/examples
    mkdir -p "$out/bin" "$root"
    cp ${trevrpc-kotlin}/share/java/core-*.jar \
      ${maven}/com/google/protobuf/protobuf-java/${versions.protobuf}/protobuf-java-${versions.protobuf}.jar \
      ${maven}/org/jetbrains/kotlinx/kotlinx-coroutines-core-jvm/${versions.coroutines}/kotlinx-coroutines-core-jvm-${versions.coroutines}.jar \
      ${maven}/org/jetbrains/kotlin/kotlin-stdlib/${versions.kotlin}/kotlin-stdlib-${versions.kotlin}.jar \
      "$root/"
    jars=$(echo "$root"/*.jar | tr ' ' :)

    cp -R --no-preserve=mode ${bindings}/kotlin gen
    mapfile -t java < <(find gen -name '*.java')
    javac --release 8 -Xlint:-options -cp "$jars" -d "$root/classes" "''${java[@]}"
    # Each program in a package of its own, as all three are a Client.kt.
    for example in ${toString sources.names}; do
      mkdir "$example"
      { echo "package $example"; cat ${sources}/$example/Client.kt; } > "$example/Client.kt"
    done
    mapfile -t generated < <(find gen -name '*.kt')
    # Its name is that of its class.
    cp ${./kotlin/Main.kt} Main.kt
    kotlinc -Werror -no-stdlib -no-reflect -cp "$jars:$root/classes" -d "$root/classes" \
      Main.kt */Client.kt "''${generated[@]}"

    library=${trevrpc-kotlin-native}/lib/libtrevrpc_jni${stdenv.hostPlatform.extensions.sharedLibrary}
    for example in ${toString sources.names}; do
      cat > "$out/bin/$example-client" <<EOF
    #!${runtimeShell}
    exec ${lib.getExe' jdk25 "java"} --enable-native-access=ALL-UNNAMED \
      -Djavax.net.ssl.trustStore="\$TRUST_STORE" -Djavax.net.ssl.trustStorePassword=password \
      -Dzip.trev.trevrpc.library=$library -cp "$jars:$root/classes" MainKt $example
    EOF
    done
    chmod +x "$out"/bin/*
  ''
