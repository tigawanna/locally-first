plugins {
    kotlin("jvm") version "2.2.21"
    application
}
repositories { mavenCentral(); google() }
dependencies {
    implementation("androidx.sqlite:sqlite-bundled:2.7.1")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.9.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.2")
}
application { mainClass.set("ConformanceKt") }
