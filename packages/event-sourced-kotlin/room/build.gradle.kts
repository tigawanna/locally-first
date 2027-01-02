plugins {
    alias(libs.plugins.kotlin.multiplatform)
    alias(libs.plugins.android.library)
    alias(libs.plugins.ksp)
    `maven-publish`
}

kotlin {
    explicitApi()
    jvmToolchain(21)
    jvm()
    android {
        namespace = "io.github.tigawanna.eventlog.room"
        compileSdk = 36
        minSdk = 23
    }
    sourceSets {
        jvmTest { kotlin.srcDir("../core/src/testBackend/kotlin") }
        commonMain.dependencies {
            api(project(":core"))
            api(libs.room.runtime)
        }
        jvmTest.dependencies {
            implementation(kotlin("test"))
            implementation(libs.sqlite.bundled)
        }
    }
}

dependencies {
    add("kspJvmTest", libs.room.compiler)
}

publishing.publications.withType<MavenPublication>().configureEach {
    artifactId = artifactId.replaceFirst("room", "event-sourced-kotlin-room")
}

tasks.withType<Test>().configureEach {
    testLogging { exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL }
}
