package com.example

import io.micrometer.observation.Observation
import io.micrometer.observation.ObservationHandler
import io.micrometer.observation.ObservationRegistry
import io.micrometer.observation.contextpropagation.ObservationThreadLocalAccessor
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.map
import org.reactivestreams.Publisher
import org.reactivestreams.Subscription
import org.springframework.core.ReactiveAdapterRegistry
import reactor.core.CoreSubscriber
import reactor.util.context.Context as ReactorContext
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.Test
import kotlin.test.fail

/**
 * Reproducer for the Spring Framework 7.0.8 `Flow → Flux` adapter
 * regression (PR https://github.com/spring-projects/spring-framework/pull/36667,
 * issue https://github.com/spring-projects/spring-framework/issues/36929).
 *
 * The adapter attaches a `PropagationContextElement` that, during
 * `request(n)`, calls `ThreadContextElement.updateThreadContext` twice on
 * the same thread but `restoreThreadContext` only once — leaving an
 * unbalanced Observation scope on the thread-local stack and tripping
 * `ObservationThreadLocalAccessor.restore`'s contract assertion.
 *
 * Test outcome:
 *   • spring-core 7.0.7 → no PropagationContextElement on the adapter → no asymmetric push/pop → PASSES.
 *   • spring-core 7.0.8 → PropagationContextElement attached → assertion fires → FAILS.
 *
 * Flip the version in build.gradle.kts to bisect.
 */
class FlowToFluxAdapterTest {

    @Test
    fun `Flow to Flux adapter must not corrupt observation thread-local stack`() {
        val registry: ObservationRegistry = observationRegistry()
        val secured: Observation = Observation.start("spring.security.http.secured.requests", registry)
        val datafetcher: Observation = Observation.start("graphql.datafetcher", registry)
        val flow: Flow<String> = sharedFlowFilterMap()
        val swallowedErrors: UncaughtErrors = captureErrorsThatWouldBeSilentlySwallowed()

        // Production sequence:
        //   1. secured.requests scope is open.
        //   2. controller method runs with datafetcher scope open — that's
        //      when Spring adapts the returned Flow to a Publisher
        //      (PropagationContextElement captures the TL snapshot here).
        //   3. controller returns → datafetcher scope closes.
        //   4. WebSocket subscriber starts pulling → request(1) on the
        //      FlowSubscription → PropagationContextElement re-applies its
        //      snapshot.
        secured.openScope().use {
            val publisher: Publisher<*> = withScopeOpen(datafetcher) {
                adaptFlowToPublisher(flow)
            }
            val subscription: Subscription = subscribeWithReactorContext(publisher, observation = datafetcher)
            subscription.request(1)
        }

        swallowedErrors.assertNoRestoreContractFailure()
    }
}

// ─── Helpers ────────────────────────────────────────────────────────────

/**
 * Observation registry with a no-op handler. Needed because
 * `Observation.openScope()` short-circuits when no handler is registered —
 * no handler, no scope on the TL stack, nothing to corrupt.
 */
private fun observationRegistry(): ObservationRegistry =
    ObservationRegistry.create().apply {
        observationConfig().observationHandler(ObservationHandler<Observation.Context> { true })
        // The static accessor uses its own default registry. Wire it to ours
        // so PropagationContextElement's setValue/restore operate on this registry's TL stack.
        ObservationThreadLocalAccessor.getInstance().observationRegistry = this
    }

/**
 * `.filter`/`.map` over a SharedFlow — production's shape. After
 * `FlowAsFlux.subscribe` wraps this in `flowOn(reactorContext)`, the
 * resulting `ChannelFlowOperatorImpl` routes collection through
 * `ChannelFlowKt.withContextUndispatched`, which is what issues the
 * second `updateThreadContext` call.
 */
private fun sharedFlowFilterMap(): Flow<String> {
    val source = MutableSharedFlow<String>(
        replay = 0,
        extraBufferCapacity = 1,
        onBufferOverflow = BufferOverflow.DROP_OLDEST,
    ).asSharedFlow()
    return source.filter { true }.map { it.uppercase() }
}

/**
 * Run [block] with [observation] scope open, then close it. Mimics the
 * controller method body: the scope is open while Spring is adapting the
 * Flow to a Publisher (PropagationContextElement captures it then), then
 * closes before the subscriber pulls.
 */
private inline fun <T> withScopeOpen(observation: Observation, block: () -> T): T =
    observation.openScope().use { block() }

/**
 * Adapt a Kotlin Flow to a Reactive Streams Publisher via Spring's shared
 * `ReactiveAdapterRegistry`. On 7.0.8 this attaches a
 * `PropagationContextElement` to the resulting `FlowSubscription`'s
 * coroutine context — that's the regression we're testing for.
 */
private fun adaptFlowToPublisher(flow: Flow<*>): Publisher<*> {
    val adapter = ReactiveAdapterRegistry.getSharedInstance().getAdapter(Flow::class.java)
        ?: fail("No ReactiveAdapter for Flow — kotlinx-coroutines-reactor missing from classpath?")
    return adapter.toPublisher<Any>(flow)
}

/**
 * Subscribe synchronously and return the [Subscription]. Two things matter
 * here for the reproducer:
 *
 *  1. The subscriber must be a Reactor [CoreSubscriber] with a NON-EMPTY
 *     `currentContext()`. `FlowAsFlux.subscribe` checks
 *     `!subscriber.currentContext().isEmpty` and only then wraps the Flow
 *     in `flowOn(reactorContext)` — which produces the ChannelFlowOperator
 *     that triggers the second `updateThreadContext` call. A plain
 *     `reactivestreams.Subscriber` is wrapped by Reactor in a
 *     `StrictSubscriber` with an empty context, and this path is skipped.
 *
 *  2. The Reactor context must carry [observation] under
 *     `ObservationThreadLocalAccessor.KEY`. PropagationContextElement's
 *     `updateThreadContext` inside `withContextUndispatched` calls
 *     `ContextSnapshotFactory.captureFrom(reactorContext)`, which reads
 *     ONLY the reactor context — not thread-locals. Without an observation
 *     entry, the second push captures an empty snapshot and the
 *     asymmetric push/pop never materializes.
 *
 * Production gets both for free via Spring's `ContextDataFetcherDecorator`
 * and context-propagation hooks; we wire them explicitly.
 */
private fun subscribeWithReactorContext(publisher: Publisher<*>, observation: Observation): Subscription {
    val ref = AtomicReference<Subscription?>(null)
    val subscriber = object : CoreSubscriber<Any> {
        override fun currentContext(): ReactorContext =
            ReactorContext.of(ObservationThreadLocalAccessor.KEY, observation)
        override fun onSubscribe(s: Subscription) { ref.set(s) }
        override fun onNext(t: Any) {}
        override fun onError(t: Throwable) {}
        override fun onComplete() {}
    }
    publisher.subscribe(subscriber)
    return ref.get() ?: fail("onSubscribe was never called — adapter mis-behaved")
}

/**
 * Captures errors from `Thread.setDefaultUncaughtExceptionHandler`. When
 * the bug fires, the `AssertionError` from
 * `ObservationThreadLocalAccessor.restore` is wrapped by kotlinx-coroutines
 * as `CoroutinesInternalError` and routed through
 * `DispatchedTask.handleFatalException` → the thread's uncaught handler.
 * It does NOT propagate back to the caller of `request(1)` even on
 * `Dispatchers.Unconfined` — verified by observation: without this capture,
 * JUnit reports PASS while the error prints to stderr.
 *
 * Restores the previous handler on `assertNoRestoreContractFailure`.
 */
private fun captureErrorsThatWouldBeSilentlySwallowed(): UncaughtErrors {
    val capture = UncaughtErrors(Thread.getDefaultUncaughtExceptionHandler())
    Thread.setDefaultUncaughtExceptionHandler { _, e -> capture.record(e) }
    return capture
}

private class UncaughtErrors(private val previous: Thread.UncaughtExceptionHandler?) {
    private val first = AtomicReference<Throwable?>(null)

    fun record(error: Throwable) {
        first.compareAndSet(null, error)
    }

    /**
     * Pass iff no `ObservationThreadLocalAccessor.restore` assertion was
     * thrown. Restores the previous default uncaught handler regardless.
     */
    fun assertNoRestoreContractFailure() {
        Thread.setDefaultUncaughtExceptionHandler(previous)
        val error = first.get() ?: return
        val restoreAssertion = error.causeChain().firstOrNull {
            it is AssertionError &&
                it.message?.contains("to which we're restoring is not the same") == true
        }
        if (restoreAssertion != null) {
            throw AssertionError(
                "Flow → Flux adapter corrupted the observation TL stack: " +
                    "ObservationThreadLocalAccessor.restore threw — bug reproduced. " +
                    "Root cause: ${restoreAssertion.message}",
                error,
            )
        }
        // Some other uncaught error — surface it so we don't silently mask environment issues.
        throw AssertionError("Unexpected uncaught exception during the test", error)
    }

    private fun Throwable.causeChain(): Sequence<Throwable> = generateSequence(this) { it.cause }
}