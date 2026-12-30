plugins {
    application
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("org.apache.kafka:kafka-clients:4.4.0")
    implementation("org.duckdb:duckdb_jdbc:2.0.1.0")
    implementation("org.postgresql:postgresql:42.7.15")
    implementation("tools.jackson.core:jackson-databind:3.3.1")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.17")

    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.testcontainers:testcontainers-postgresql:2.0.5")
    testImplementation("org.testcontainers:testcontainers-kafka:2.0.5")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

application {
    mainClass = "tailcopy.Main"
    // DuckDB is written in C++, and Java 25 warns when a library loads native code without this.
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED")
}

tasks.withType<Test>().configureEach {
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}

// The quick tests. No Docker needed.
tasks.test {
    useJUnitPlatform { excludeTags("crash", "speed") }
}

val buildConnectImage = tasks.register<Exec>("buildConnectImage") {
    description = "Builds the Debezium image, so the Docker tests use the same one as compose.yaml."
    commandLine("docker", "compose", "build", "--quiet", "connect")
}

// These two start their own Postgres, Kafka and Debezium in Docker, so they take longer.
fun dockerTest(name: String, tag: String, about: String) = tasks.register<Test>(name) {
    description = about
    group = "verification"
    dependsOn(buildConnectImage)
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags(tag) }
    testLogging { showStandardStreams = true }
    outputs.upToDateWhen { false } // Always run it, even if no code changed.
}

dockerTest("crashTest", "crash", "Kills Tailcopy mid-run and checks that the copy still matches Postgres.")
dockerTest("speedTest", "speed", "Measures changes per second and delay on this computer.")
