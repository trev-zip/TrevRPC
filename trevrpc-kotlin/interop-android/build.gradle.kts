import com.android.build.api.artifact.SingleArtifact
import org.gradle.api.DefaultTask
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.tasks.InputFile
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskAction
import zip.trev.trevrpc.buildlogic.GenerateProtoSources

/**
 * Checks R8's output for a minified build: the Rust client's library finds Kotlin's callbacks and
 * its own native methods by name, which the rules in core's JAR keep.
 */
abstract class VerifyShrinking : DefaultTask() {
    /** R8's `seeds.txt` beside its mapping, which names each class and member a keep rule kept. */
    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val seedsFile: RegularFileProperty

    @TaskAction
    fun verify() {
        val seeds =
            seedsFile
                .get()
                .asFile
                .readLines()
                .toSet()
        for (seed in REQUIRED_SEEDS) {
            check(seed in seeds) { "no keep rule kept $seed" }
        }
    }

    private companion object {
        val REQUIRED_SEEDS =
            listOf(
                "zip.trev.trevrpc.Native: void load()",
                "zip.trev.trevrpc.UnaryCallback: void done(byte[],byte[][],byte[][],byte[][])",
                "zip.trev.trevrpc.SignalCallback: void wake()",
                "zip.trev.trevrpc.DoneCallback: void done(byte[][])",
                "zip.trev.trevrpc.ServerVerifier: java.lang.String verify(byte[][],java.lang.String)",
            )
    }
}

plugins {
    alias(libs.plugins.android.application)
}

android {
    namespace = "zip.trev.trevrpc.interop.android"
    compileSdk {
        version = release(37) { minorApiLevel = 0 }
    }
    buildToolsVersion = "37.0.0"

    defaultConfig {
        applicationId = "zip.trev.trevrpc.interop.android"
        minSdk = 24
        targetSdk = 36
        versionCode = 1
        versionName = "1"
        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
        // protovalidate-javalite and cel-java use java.time, which Android has from API 26 on.
        isCoreLibraryDesugaringEnabled = true
    }

    // The scenarios run on the debug build. The minified build checks the shrinker rules in core's
    // JAR; nothing installs it.
    buildTypes {
        release {
            isMinifyEnabled = true
            proguardFiles(getDefaultProguardFile("proguard-android-optimize.txt"), "proguard-rules.pro")
        }
    }

    // The scenarios read the interop dictionary from the compression golden vectors.
    sourceSets.getByName("androidTest").resources.srcDir(rootProject.layout.projectDirectory.dir("../testdata"))

    // The load benchmark's measuring is plain Kotlin, tested on the host.
    testOptions.unitTests.all { it.useJUnitPlatform() }
}

// protoc-gen-protovalidate-javalite's executable JAR, which compiles the interop schemas'
// buf.validate rules for the validation scenario's client-side check, from the release of the
// runtime that zip.trev.trevrpc:protovalidate-javalite uses.
val rulesPlugin =
    configurations.create("validationRulesPlugin") {
        isCanBeConsumed = false
        isCanBeResolved = true
        isTransitive = false
    }

/**
 * The Echo, UnreliableEcho, DroppableEcho, CompressedEcho, ValidatedEcho, EditionsEcho (an edition
 * 2024 schema), EarlyDataEcho and ValidationBench clients, from the shared interop schemas, which are the single
 * source of truth for every runtime, and the compiled rules of their requests. The messages are
 * generated for protobuf-javalite, the runtime Android apps use. Lite code does not refer to the files a schema imports only for their options, so
 * neither `trevrpc/options.proto`, which `unreliable.proto` and `compressed.proto` import from its own
 * include root, nor `buf/validate/validate.proto`, whose classes protovalidate-javalite's runtime
 * holds, is compiled.
 */
val generateInteropClient =
    tasks.register<GenerateProtoSources>("generateInteropClient") {
        schemaRoot.set(rootProject.layout.projectDirectory.dir("../interop/proto"))
        importRoots.from(rootProject.layout.projectDirectory.dir("../proto"))
        schemas.set(
            listOf(
                "interop.proto",
                "unreliable.proto",
                "compressed.proto",
                "validated.proto",
                "validation_bench.proto",
                "editions.proto",
                "early_data.proto",
            ),
        )
        lite.set(true)
        validationRulesPlugin.from(rulesPlugin)
        generatorInstall.set(project(":protoc-gen-trevrpc-kotlin").layout.buildDirectory.dir("install/protoc-gen-trevrpc-kotlin"))
        javaOutput.set(layout.buildDirectory.dir("generated/interop/java"))
        kotlinOutput.set(layout.buildDirectory.dir("generated/interop/kotlin"))
        dependsOn(":protoc-gen-trevrpc-kotlin:installDist")
    }

androidComponents.onVariants { variant ->
    variant.sources.java?.addGeneratedSourceDirectory(generateInteropClient, GenerateProtoSources::getJavaOutput)
    variant.sources.kotlin?.addGeneratedSourceDirectory(generateInteropClient, GenerateProtoSources::getKotlinOutput)
    if (variant.buildType == "release") {
        tasks.register<VerifyShrinking>("verifyShrinking") {
            val mapping = variant.artifacts.get(SingleArtifact.OBFUSCATION_MAPPING_FILE)
            seedsFile.set(layout.file(mapping.map { it.asFile.resolveSibling("seeds.txt") }))
        }
    }
}

dependencies {
    implementation(project(":core"))
    // The app adds the protobuf runtime its generated messages use; TrevRPC leaves it out.
    implementation(libs.protobuf.javalite)
    coreLibraryDesugaring(libs.desugar.jdk.libs)
    // The validation scenario, and the load benchmark with client-validation on, check requests on
    // the client too, as an Android app does.
    androidTestImplementation(project(":protovalidate-javalite"))
    add(rulesPlugin.name, variantOf(libs.protovalidate.javalite.protoc.plugin) { classifier("jdk17") })
    androidTestImplementation(libs.android.test.junit)
    androidTestImplementation(libs.android.test.runner)

    testImplementation(platform(libs.junit.bom))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation(libs.coroutines.test)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.register("resolveAndLockAll") {
    dependsOn("dependencies")
    doFirst {
        require(gradle.startParameter.isWriteDependencyLocks) {
            "$path must be run with --write-locks"
        }
    }
}
