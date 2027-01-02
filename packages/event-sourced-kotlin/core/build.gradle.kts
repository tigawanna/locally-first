plugins {
    alias(libs.plugins.kotlin.multiplatform)
    alias(libs.plugins.kotlin.serialization)
    alias(libs.plugins.android.library)
    `maven-publish`
}

kotlin {
    explicitApi()
    jvmToolchain(21)
    jvm()
    android {
        namespace = "io.github.tigawanna.eventlog"
        compileSdk = 36
        minSdk = 23
    }
    sourceSets {
        // The tests of `:room` use the same in-memory server.
        jvmTest { kotlin.srcDir("src/testBackend/kotlin") }
        commonMain.dependencies {
            api(libs.coroutines.core)
            api(libs.serialization.json)
            api(libs.sqlite)
        }
        jvmTest.dependencies {
            implementation(kotlin("test"))
            implementation(libs.coroutines.test)
            implementation(libs.sqlite.bundled)
        }
    }
}

publishing.publications.withType<MavenPublication>().configureEach {
    artifactId = artifactId.replaceFirst("core", "event-sourced-kotlin")
}

tasks.withType<Test>().configureEach {
    maxParallelForks = 4
    inputs.property("historiesMultiplier", providers.environmentVariable("HISTORIES_MULTIPLIER").orElse("1"))
    testLogging { exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL }
}
