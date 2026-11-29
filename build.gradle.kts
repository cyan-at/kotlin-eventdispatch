plugins {
    kotlin("multiplatform") version "2.0.21"
}

group = "io.github.cyan-at"
version = "0.3.0"

kotlin {
    jvmToolchain(17)

    jvm {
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
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.8.1")
        }
        jvmTest.dependencies {
            implementation(kotlin("test-junit"))
            implementation("junit:junit:4.13.2")
            implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.7.3")
        }
    }
}
