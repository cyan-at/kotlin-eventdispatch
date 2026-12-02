plugins {
    kotlin("multiplatform") version "2.0.21"
    id("com.vanniktech.maven.publish") version "0.34.0"
}

// JitPack serves builds under its own group; Maven Central under the verified namespace
group = if (System.getenv("JITPACK") == "true") "com.github.pontlabsai" else "io.github.pontlabsai"
version = "0.3.3"

kotlin {
    jvmToolchain(17)

    jvm {
        withJava() // Java tests (src/jvmTest/java): the library as Java code sees it
        testRuns["test"].executionTask.configure {
            useJUnit()
            // conformance runner: -Dspec=..., -Dstress=N, -Dseed=S, -Dmaxdelay=MS
            for (p in listOf("spec", "stress", "seed", "maxdelay")) {
                System.getProperty(p)?.let { systemProperty(p, it) }
            }
            if (System.getProperty("spec") == null) systemProperty("spec", rootDir.resolve("spec").path)
            testLogging {
                events("failed", "skipped")
                exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
            }
        }
    }

    compilerOptions {
        freeCompilerArgs.add("-Xexpect-actual-classes")
    }

    sourceSets {
        commonMain.dependencies {
            api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.8.1") // Job, CoroutineContext are in the public API
        }
        jvmTest.dependencies {
            implementation(kotlin("test-junit"))
            implementation("junit:junit:4.13.2")
            implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.7.3")
        }
    }
}

mavenPublishing {
    publishToMavenCentral()
    // signing needs a key, which only the release workflow has (local and JitPack builds skip it)
    if (providers.gradleProperty("signingInMemoryKey").isPresent) signAllPublications()

    pom {
        name.set("eventdispatch")
        description.set("Kotlin Multiplatform implementation of eventdispatch: events dispatched from a queue, each finish deciding what runs next.")
        inceptionYear.set("2026")
        url.set("https://github.com/pontlabsai/kotlin-eventdispatch")
        licenses {
            license {
                name.set("The Apache License, Version 2.0")
                url.set("https://www.apache.org/licenses/LICENSE-2.0.txt")
                distribution.set("repo")
            }
        }
        developers {
            developer {
                id.set("cyan-at")
                name.set("cyan-at")
                url.set("https://github.com/cyan-at")
            }
        }
        scm {
            url.set("https://github.com/pontlabsai/kotlin-eventdispatch")
            connection.set("scm:git:git://github.com/pontlabsai/kotlin-eventdispatch.git")
            developerConnection.set("scm:git:ssh://git@github.com/pontlabsai/kotlin-eventdispatch.git")
        }
    }
}
