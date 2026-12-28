plugins {
    kotlin("jvm")
}

java {
    toolchain.languageVersion.set(JavaLanguageVersion.of(25))
    sourceCompatibility = JavaVersion.VERSION_1_8
    targetCompatibility = JavaVersion.VERSION_1_8
}

kotlin {
    jvmToolchain(25)
    compilerOptions {
        jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_1_8)
        allWarningsAsErrors.set(true)
        freeCompilerArgs.add("-Xjdk-release=8")
    }
}

// The tests run on the build's JDK, and JUnit's functions are for Java 17.
tasks.compileTestKotlin {
    compilerOptions {
        jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17)
        freeCompilerArgs.set(listOf("-Xjdk-release=17"))
    }
}

tasks.compileTestJava {
    sourceCompatibility = "17"
    targetCompatibility = "17"
}

// protobuf-java, for the tests that run core's protobuf code on it as well as on protobuf-javalite.
val protobufJava =
    configurations.create("protobufJava") {
        isCanBeConsumed = false
        isCanBeResolved = true
        isTransitive = false
    }

// The few classes of Android's that core uses there, which this plain JVM module compiles against
// instead of the SDK. They stay off the published JAR.
val android = sourceSets.create("android")

dependencies {
    compileOnly(android.output)
    add(protobufJava.name, libs.protobuf.java)
    api(libs.coroutines.core)
    // Compiling against protobuf-javalite keeps core to the API both protobuf runtimes share. The
    // application adds the runtime its generated messages use, protobuf-javalite or protobuf-java,
    // so it stays off the published dependencies: the two runtimes hold the same classes, and a
    // dependency on either would clash with an application that uses the other.
    compileOnly(libs.protobuf.javalite)

    testImplementation(platform(libs.junit.bom))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation(libs.coroutines.test)
    testImplementation(libs.protobuf.javalite)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// The Rust client's library for each of Android's ABIs, `lib/<abi>/libtrevrpc_jni.so`, which Android
// packages from a JAR, and the licenses of what they contain. The Nix package builds them from
// trevrpc-rust/crates/trevrpc-jni and puts them here. Without them the JAR only works on a JVM that is
// told where its library is, as the tests are.
tasks.jar {
    from("native") { include("lib/**") }
    from("native/THIRD-PARTY-LICENSES") { into("META-INF") }
}

tasks.test {
    useJUnitPlatform()
    jvmArgs("--enable-native-access=ALL-UNNAMED", "-Xcheck:jni")
    // The library for this machine, and the server that the tests call, trevrpc-pyo3's example
    // test_server. Without them the tests that call a server are skipped.
    providers.environmentVariable("TREVRPC_JNI_LIBRARY").orNull?.let { systemProperty("zip.trev.trevrpc.library", it) }
    providers.environmentVariable("TREVRPC_TEST_SERVER").orNull?.let { environment("TREVRPC_TEST_SERVER", it) }
    systemProperty("trevrpc.protobuf.runtime", "javalite")
}

// core compiles against protobuf-javalite, but applications run it on either runtime. This runs the
// tests of its protobuf code, compiled against protobuf-javalite as core is, on protobuf-java.
val testProtobufJava =
    tasks.register<Test>("testProtobufJava") {
        description = "Runs the protobuf tests on protobuf-java instead of protobuf-javalite."
        group = "verification"
        val test = sourceSets.test.get()
        testClassesDirs = test.output.classesDirs
        classpath = test.runtimeClasspath.filter { !it.name.startsWith("protobuf-javalite-") } + protobufJava
        useJUnitPlatform()
        filter {
            includeTestsMatching("zip.trev.trevrpc.ProtobufTest")
            includeTestsMatching("zip.trev.trevrpc.StatusTest")
        }
        systemProperty("trevrpc.protobuf.runtime", "java")
    }

tasks.check {
    dependsOn(testProtobufJava)
}
