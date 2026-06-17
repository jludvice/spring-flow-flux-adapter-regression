# spring-flow-flux-adapter-regression

Standalone reproducer for [spring-projects/spring-framework#36929](https://github.com/spring-projects/spring-framework/issues/36929) — Spring 7.0.8's `Flow → Flux` adapter attaches a `PropagationContextElement` that calls `updateThreadContext` twice on the same thread but `restoreThreadContext` only once, corrupting the Micrometer Observation thread-local stack and tripping `ObservationThreadLocalAccessor.restore`'s contract assertion.

## Run

```sh
./gradlew test
```

## Outcomes

Controlled by `spring-core` in [`build.gradle.kts`](build.gradle.kts):

- `7.0.7` → no `PropagationContextElement` on the adapter → **test PASSES**
- `7.0.8` → `PropagationContextElement` attached → assertion fires → **test FAILS** with `CoroutinesInternalError` wrapping `AssertionError: Observation <...> to which we're restoring is not the same...`

The single test file [`FlowToFluxAdapterTest.kt`](src/test/kotlin/com/example/FlowToFluxAdapterTest.kt) documents which ingredients matter and why.