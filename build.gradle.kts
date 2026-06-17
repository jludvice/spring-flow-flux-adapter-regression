plugins {
    kotlin("jvm") version "2.4.0"
}

repositories {
    mavenCentral()
}

dependencies {
    // Spring Framework — the library whose 7.0.8 change introduced the regression.
    // Switching between 7.0.7 and 7.0.8 here is the binary search this reproducer
    // is designed for.
    //   7.0.7 → no PropagationContextElement on the Flow→Flux adapter → test PASSES
    //   7.0.8 → PropagationContextElement attached → asymmetric push/pop → test FAILS
    implementation("org.springframework:spring-core:7.0.8")

    // Micrometer observation + context-propagation are the contract being violated
    // by Spring's adapter. Versions match those Spring Boot 4.0.7 pulls transitively.
    implementation("io.micrometer:micrometer-observation:1.16.6")
    implementation("io.micrometer:context-propagation:1.2.1")

    // kotlinx-coroutines provides the Flow and the ChannelFlowOperator that
    // FlowSubscription drives. Reactor is needed because Spring's adapter
    // converts Flow → Reactor Flux which we then subscribe to via a Reactive
    // Streams subscriber.
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-reactor:1.11.0")
    implementation("io.projectreactor:reactor-core:3.8.6")

    testImplementation(kotlin("test"))
    testRuntimeOnly("ch.qos.logback:logback-classic:1.5.18")
}

kotlin {
    jvmToolchain(21)
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "failed", "skipped")
        showStandardStreams = true
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}
