"""
FDv2 data system coordinator: manages initializers and synchronizers to
obtain and keep the SDK's data up-to-date, operating with an optional
persistent store in read-only or read/write mode.
"""

import asyncio
import inspect
import time
from typing import Any, Callable, Dict, List, Mapping, Optional

from ldclient.async_config import AsyncConfig, AsyncDataSystemConfig
from ldclient.config import DataSourceBuilder
from ldclient.feature_store import _FeatureStoreDataSetSorter
from ldclient.impl.aio.concurrency import (
    AsyncEvent,
    AsyncLock,
    AsyncQueue,
    AsyncRepeatingTask,
    AsyncTaskRunner,
    TaskHandle,
    join_handle,
    spawn_handle
)
from ldclient.impl.datasystem import (
    AsyncDataSystem,
    DataAvailability,
    DiagnosticSource
)
from ldclient.impl.datasystem.async_store import AsyncStore
from ldclient.impl.datasystem.fdv2_common import (
    ConditionDirective,
    DataSourceStatusProviderImpl,
    DataStoreStatusProviderImpl,
    _FDv2Base,
    _StateAgeTracker,
    _SynchronizerList,
    fallback_condition,
    fdv1_fallback_ttl,
    recovery_condition
)
from ldclient.impl.datasystem.store import _decode
from ldclient.impl.listeners import Listeners
from ldclient.impl.overrides import (
    AsyncOverrideStoreView,
    OverrideLayer,
    OverrideSinkImpl
)
from ldclient.impl.util import (
    _Fail,
    fallback_directive_from_headers,
    log,
    monotonic_seconds
)
from ldclient.interfaces import (
    AsyncFeatureStore,
    AsyncReadOnlyStore,
    AsyncSynchronizer,
    DataSourceErrorInfo,
    DataSourceErrorKind,
    DataSourceState,
    DataStoreMode,
    DataStoreStatus,
    FlagChange,
    OverrideSource
)
from ldclient.versioned_data_kind import VersionedDataKind

# How often the fallback, recovery, and Fallback TTL deadlines are checked, in seconds.
_CONDITION_CHECK_INTERVAL = 10


class _AsyncFeatureStoreClientWrapper(AsyncFeatureStore):
    """Adds availability tracking around an async feature store.

    Every store operation runs through a wrapper that watches for failures. When
    an operation fails, the wrapper marks the store unavailable and starts a
    background task that polls the store's ``is_available`` method every half
    second. When the store recovers, the wrapper reports the new status to the
    sink and stops polling.

    The status sink is any callable that accepts a :class:`DataStoreStatus`.
    """

    def __init__(self, store: AsyncFeatureStore, status_sink: Callable[[DataStoreStatus], None]):
        """Constructs an instance wrapping ``store``.

        :param store: the async feature store to wrap
        :param status_sink: a callable that receives status updates
        """
        self._store = store
        self._status_sink = status_sink
        self._monitoring_enabled = self.is_monitoring_enabled()

        self._last_available = True
        self._poller: Optional[AsyncRepeatingTask] = None
        self._closed = False

    async def init(self, all_data: Mapping[VersionedDataKind, Mapping[str, dict]]) -> None:
        await self._wrap(lambda: self._store.init(_FeatureStoreDataSetSorter.sort_all_collections(all_data)))

    async def get(self, kind: VersionedDataKind, key: str) -> Optional[Any]:
        return await self._wrap(lambda: self._store.get(kind, key))

    async def all(self, kind: VersionedDataKind) -> Dict[str, Any]:
        return await self._wrap(lambda: self._store.all(kind))

    async def upsert(self, kind: VersionedDataKind, item: dict) -> bool:
        return await self._wrap(lambda: self._store.upsert(kind, item))

    async def delete(self, kind: VersionedDataKind, key: str, version: int) -> bool:
        return await self._wrap(lambda: self._store.delete(kind, key, version))

    @property
    def initialized(self) -> bool:
        return self._store.initialized

    async def is_initialized(self) -> bool:
        """Queries the inner store's initialized state.

        Runs through the availability wrapper so a failed query marks the store
        unavailable like any other operation.
        """
        return await self._wrap(lambda: self._store.is_initialized())

    def disable_cache(self) -> None:
        """Disables the inner store's cache if it supports it."""
        inner_disable = getattr(self._store, "disable_cache", None)
        if callable(inner_disable):
            inner_disable()

    def is_monitoring_enabled(self) -> bool:
        """Returns whether the inner store opts in to availability monitoring.

        Delegates to the store's own opt-in. A store that does not report
        availability is not polled, so it is never marked unavailable with no
        path back to recovery.
        """
        store_check = getattr(self._store, "is_monitoring_enabled", None)
        if not callable(store_check):
            return False
        return store_check()

    async def _wrap(self, fn: Callable):
        try:
            return await fn()
        except BaseException:
            if self._monitoring_enabled:
                self._update_availability(False)
            raise

    def _update_availability(self, available: bool) -> None:
        if self._closed:
            return
        if available == self._last_available:
            return

        self._last_available = available
        poller_to_stop = None
        task_to_start = None

        if available:
            poller_to_stop = self._poller
            self._poller = None
            log.warning("Persistent store is available again")
        else:
            log.warning("Detected persistent store unavailability; updates will be cached until it recovers")
            if self._poller is None:
                task_to_start = AsyncRepeatingTask.at_interval("ldclient.check-availability", 0.5, 0, self._check_availability)
                self._poller = task_to_start

        self._status_sink(DataStoreStatus(available, True))

        if poller_to_stop is not None:
            poller_to_stop.stop()

        if task_to_start is not None:
            task_to_start.start()

    async def _check_availability(self) -> None:
        try:
            if await self._store.is_available():  # type: ignore[attr-defined]
                self._update_availability(True)
        except BaseException as e:
            log.error("Unexpected error from data store status function: %s", e)

    async def close(self) -> None:
        """Stops the availability poller and closes the inner store.

        Does nothing on a later call, so closing more than once is safe.
        """
        if self._closed:
            return
        self._closed = True

        poller_to_stop = self._poller
        self._poller = None
        if poller_to_stop is not None:
            poller_to_stop.stop()
            try:
                await asyncio.wait_for(poller_to_stop.wait_stopped(), timeout=5)
            except asyncio.TimeoutError:
                log.warning("Timed out waiting for the persistent store availability poller to stop")

        close = getattr(self._store, "close", None)
        if callable(close):
            try:
                result = close()
                if inspect.isawaitable(result):
                    await result
            except Exception as e:
                log.warning("Error closing the persistent store: %s", e)


class _AsyncReadOnlyStoreView(AsyncReadOnlyStore):
    """Async read-only view of the FDv2 data system store.

    Serves every read from the store's active store, so a held instance follows
    the swap from the persistent store to the in-memory store once it has data.
    The active store may be the synchronous in-memory store, whose reads return
    a value directly, or the async persistent store, whose reads are awaitable;
    the view awaits only when the read result is awaitable. Items that a custom
    persistent store keeps as raw dicts are decoded into model objects; items
    that are already models pass through unchanged.
    """

    def __init__(self, store: AsyncStore):
        self._store = store

    async def get(self, kind: VersionedDataKind, key: str) -> Optional[Any]:
        item = self._store.get_active_store().get(kind, key)
        if inspect.isawaitable(item):
            item = await item
        return _decode(kind, item)

    async def all(self, kind: VersionedDataKind) -> Dict[str, Any]:
        items = self._store.get_active_store().all(kind)
        if inspect.isawaitable(items):
            items = await items
        return {key: _decode(kind, value) for key, value in items.items()}


class AsyncFDv2(_FDv2Base, AsyncDataSystem):
    """
    AsyncFDv2 is an implementation of the AsyncDataSystem interface that uses the Flag Delivery V2 protocol
    for obtaining and keeping data up-to-date. Additionally, it operates with an optional persistent
    store in read-only or read/write mode.
    """

    _store: AsyncStore

    def __init__(
        self,
        config: AsyncConfig,
        data_system_config: AsyncDataSystemConfig,
    ):
        """
        Initialize a new AsyncFDv2 data system.

        :param config: the SDK configuration
        :param data_system_config: the data system configuration — initializers,
            synchronizers, and the optional persistent store
        """
        super().__init__()

        self._config = config
        self._data_system_config = data_system_config

        if config.payload_filter_key is not None:
            log.warning("Payload filtering is not supported with the FDv2 data system; the configured payload filter has no effect on FDv2 requests")

        self._synchronizers: List[DataSourceBuilder[AsyncSynchronizer]] = list(data_system_config.synchronizers) if data_system_config.synchronizers else []
        self._fdv1_fallback_synchronizer_builder = data_system_config.fdv1_fallback_synchronizer
        self._disabled = config.offline
        self._configured_with_data_sources = (
            (data_system_config.initializers is not None and len(data_system_config.initializers) > 0)
            or len(self._synchronizers) > 0
        )

        if data_system_config.data_store is not None:
            # The provider only calls monitoring methods, which the async store also has.
            self._data_store_status_provider = DataStoreStatusProviderImpl(data_system_config.data_store, self._data_store_listeners)  # type: ignore[arg-type]
            writable = data_system_config.data_store_mode == DataStoreMode.READ_WRITE
            # The async wrapper reports status through a plain callable sink, so
            # pass the provider's update method rather than the provider itself.
            wrapper = _AsyncFeatureStoreClientWrapper(data_system_config.data_store, self._data_store_status_provider.update_status)
            self._store.with_async_persistence(wrapper, writable, self._data_store_status_provider)

        self._environment_id: Optional[str] = None

        self._store_view = _AsyncReadOnlyStoreView(self._store)

        # Set only when an override source is configured. See the sync FDv2 for the roles of
        # the layer, the overlay, and the source. Building the source here makes an invalid
        # source configuration a construction error.
        self._override_source: Optional[OverrideSource] = None
        self._override_layer: Optional[OverrideLayer] = None
        self._override_sink: Optional[OverrideSinkImpl] = None
        self._overlay: Optional[AsyncOverrideStoreView] = None
        if data_system_config.override_source is not None and not self._disabled:
            self._override_source = data_system_config.override_source.build(config)
            self._override_layer = OverrideLayer()
            self._overlay = AsyncOverrideStoreView(self._store_view, self._override_layer)
            self._store.set_external_dependencies(self._override_layer)
        elif data_system_config.override_source is not None:
            log.warning("Offline mode is enabled; the override source is not started and no overrides are served")

        # Concurrency
        self._stop_event = AsyncEvent()
        self._lock = AsyncLock()
        self._active_synchronizer: Optional[AsyncSynchronizer] = None
        self._runner = AsyncTaskRunner()

    def _create_store(self, flag_change_listeners: Listeners, change_set_listeners: Listeners) -> AsyncStore:
        return AsyncStore(flag_change_listeners, change_set_listeners)

    def _persistent_store_outage_recovery(self, data_store_status: DataStoreStatus) -> None:
        """
        On store recovery, write the current data back to it. The commit runs on
        the task runner (so stop() cancels it) and is skipped once stopping, so
        it never writes to a store that stop() is closing.
        """
        if self._stop_event.is_set():
            return

        if not data_store_status.available:
            return

        if not data_store_status.stale:
            return

        async def _commit() -> None:
            err = await self._store.commit()
            if err is not None:
                log.error("Failed to reinitialize data store", exc_info=err)

        self._runner.spawn("AsyncFDv2-store-recovery", _commit)

    def start(self, set_on_ready: AsyncEvent):
        """
        Start the AsyncFDv2 data system.

        :param set_on_ready: Event to set when the system is ready or has failed
        """
        if self._disabled:
            log.warning("Data system is disabled, SDK will return application-defined default values")
            set_on_ready.set()
            return

        self._stop_event.clear()

        if self._override_source is not None and self._override_layer is not None:
            # The source runs on its own threads. Flag change notifications are delivered on
            # the event loop, like every other change notification of the async client. The
            # merged view for the change computation reads the in-memory store, which is the
            # only store that can be read synchronously. While a persistent store is the
            # active store, the dependency fan-out is limited to the in-memory data, and the
            # directly changed keys are still notified.
            loop = asyncio.get_running_loop()
            listeners = self._flag_change_listeners

            def notify(key: str) -> None:
                try:
                    loop.call_soon_threadsafe(listeners.notify, FlagChange(key))
                except RuntimeError:
                    # A reload can finish after the client closed. The loop is closed then,
                    # and the notification has nobody left to reach.
                    log.debug("Dropped the flag change notification for %s because the event loop is closed", key)

            self._override_sink = OverrideSinkImpl(self._override_layer, self._store._memory_store, notify, listeners.has_listeners)
            try:
                self._override_source.start(self._override_sink)
            except Exception as e:
                # The SDK's own file-based source does not raise from start; it logs a failed
                # load and retries it. A custom source could, and a client in an incident is
                # better served by running without its overrides than by not starting.
                log.error("Unable to start the override source; the client runs without overrides: %s", e)
                self._close_override_source("Unable to close the override source after it failed to start")
                # The source may have supplied a snapshot before it failed. Clearing the layer
                # removes it, so the client runs without overrides as logged, and a late
                # snapshot from the closed source is ignored.
                self._override_sink.close_and_clear()

        # Start the main coordination loop
        self._runner.spawn("AsyncFDv2-main", lambda: self._run_main_loop(set_on_ready))

    async def stop(self):
        """Stop the AsyncFDv2 data system and all the work it is coordinating."""
        if self._override_source is not None:
            # The sink stops accepting snapshots first, so a snapshot that the source supplies
            # while it shuts down cannot update the layer or notify listeners.
            if self._override_sink is not None:
                self._override_sink.close()
            self._close_override_source("Unable to close the override source")

        self._stop_event.set()

        async with self._lock:
            if self._active_synchronizer is not None:
                try:
                    await self._active_synchronizer.stop()
                except Exception as e:
                    log.error("Error stopping active data source: %s", e)

        # Wait for the coordinator's background work to complete
        await self._runner.stop_all(timeout=5.0)

        # The data source stops here, whichever synchronizer was active.
        self._data_source_status_provider.update_status(
            DataSourceState.OFF, self._data_source_status_provider.status.error
        )

        # Close the store
        await self._store.close()

    def _record_environment_id(self, environment_id: Optional[str]):
        if not isinstance(environment_id, str) or environment_id == '':
            return

        self._environment_id = environment_id

    def _close_override_source(self, failure_message: str) -> None:
        # A custom source can raise from close. That is logged and not raised, so the rest of
        # the client still stops, or still starts after a failed start.
        source = self._override_source
        self._override_source = None
        if source is None:
            return
        try:
            source.close()
        except Exception as e:
            log.error("%s: %s", failure_message, e)

    async def _run_main_loop(self, set_on_ready: AsyncEvent):
        """Main coordination loop that manages initializers and synchronizers."""
        try:
            self._data_source_status_provider.update_status(
                DataSourceState.INITIALIZING, None
            )

            # Run initializers first
            fallback_ttl = await self._run_initializers(set_on_ready)

            # Run synchronizers
            await self._run_synchronizers(set_on_ready, fallback_ttl)

        except Exception as e:
            log.error("Error in AsyncFDv2 main loop: %s", e)
            # Ensure ready event is set even on error
            if not set_on_ready.is_set():
                set_on_ready.set()

    async def _run_initializers(self, set_on_ready: AsyncEvent) -> Optional[float]:
        """
        Run initializers to get initial data.

        Returns the Fallback TTL to use, in seconds, when an initializer requested
        the FDv1 Fallback Directive, or None otherwise. When an initializer requests
        it, any accompanying payload is applied first so evaluations can serve the
        server-provided data while the FDv1 synchronizer spins up; the caller is
        then responsible for switching to the FDv1 Fallback Synchronizer.
        """
        if self._data_system_config.initializers is None:
            return None

        for initializer_builder in self._data_system_config.initializers:
            if self._stop_event.is_set():
                return None

            try:
                initializer = initializer_builder.build(self._config)
                log.info("Attempting to initialize via %s", initializer.name)

                basis_result = await initializer.fetch(self._store)

                if isinstance(basis_result, _Fail):
                    log.warning("Initializer %s failed: %s", initializer.name, basis_result.error)
                    # An error response can still carry the FDv1 fallback directive.
                    fallback, fallback_ttl = fallback_directive_from_headers(basis_result.headers)
                    if fallback:
                        log.warning(
                            "Initializer %s requested fallback to FDv1 protocol",
                            initializer.name,
                        )
                        # Surface the underlying error on the status so
                        # programmatic monitors can see why FDv2 shut down.
                        self._data_source_status_provider.update_status(
                            DataSourceState.INITIALIZING,
                            DataSourceErrorInfo(
                                kind=DataSourceErrorKind.UNKNOWN,
                                status_code=0,
                                time=time.time(),
                                message=basis_result.error,
                            ),
                        )
                        return fdv1_fallback_ttl(fallback_ttl)
                    continue

                basis = basis_result.value
                log.info("Initialized via %s", initializer.name)
                self._record_environment_id(basis.environment_id)

                # Apply the basis to the store
                await self._store.apply(basis.change_set, basis.persist)

                # Set ready event if and only if a selector is defined for the changeset
                selector_defined = basis.change_set.selector.is_defined()
                if selector_defined:
                    set_on_ready.set()

                if basis.fallback_to_fdv1:
                    log.warning(
                        "Initializer %s requested fallback to FDv1 protocol",
                        initializer.name,
                    )
                    return fdv1_fallback_ttl(basis.fallback_ttl)

                if selector_defined:
                    return None
            except Exception as e:
                log.error("Initializer failed with exception: %s", e)
        if self._store.is_memory_initialized():
            set_on_ready.set()
        return None

    async def _run_synchronizers(self, set_on_ready: AsyncEvent, fallback_ttl: Optional[float]):
        """Run synchronizers to keep data up-to-date."""
        # The FDv1 fallback only stands in for configured FDv2 synchronizers. With none
        # configured, an initializer's FDv1 Fallback Directive does not start it.
        if len(self._synchronizers) == 0:
            if fallback_ttl is not None:
                log.warning("Initializer requested FDv1 fallback, but no FDv2 synchronizer is configured; not falling back")
            set_on_ready.set()
            return

        self._runner.spawn(
            "AsyncFDv2-synchronizers",
            lambda: self._synchronizer_loop(set_on_ready, fallback_ttl),
        )

    async def _synchronizer_loop(self, set_on_ready: AsyncEvent, fallback_ttl: Optional[float]):
        try:
            synchronizers: _SynchronizerList[AsyncSynchronizer] = _SynchronizerList(
                self._synchronizers, self._fdv1_fallback_synchronizer_builder
            )
            if fallback_ttl is not None:
                if synchronizers.has_fdv1_fallback():
                    log.warning("Falling back to FDv1 protocol, retrying the configured synchronizers in %ds", fallback_ttl)
                else:
                    log.warning(
                        "Initializer requested FDv1 fallback but none configured, retrying the configured synchronizers in %ds",
                        fallback_ttl,
                    )
                    self._data_source_status_provider.update_status(
                        DataSourceState.INTERRUPTED,
                        self._data_source_status_provider.status.error,
                    )
                synchronizers.fall_back_to_fdv1(fallback_ttl)
            synchronizers.next()

            while not self._stop_event.is_set():
                if synchronizers.current_index < 0:
                    # Nothing is eligible, so wait for an unpark or the end of the FDv1 fallback.
                    unpark_time = synchronizers.earliest_unpark_time()
                    fallback_end_time = synchronizers.fdv1_fallback_end_time()
                    if unpark_time is not None:
                        wake_time = unpark_time if fallback_end_time is None else min(unpark_time, fallback_end_time)
                        delay = wake_time - monotonic_seconds()
                        log.warning("All synchronizers are backing off; the next attempt is in %ds", delay)
                    elif fallback_end_time is not None:
                        delay = fallback_end_time - monotonic_seconds()
                        log.warning("No synchronizer is available until the FDv1 fallback ends in %ds", delay)
                    else:
                        log.warning("No synchronizers are eligible")
                        break
                    self._data_source_status_provider.update_status(DataSourceState.INTERRUPTED, None)
                    if await self._stop_event.wait(max(delay, 0)):
                        break
                    if synchronizers.maybe_end_fdv1_fallback():
                        log.info("Fallback TTL elapsed, restarting FDv2 data sources")
                    # Select the most-preferred eligible synchronizer.
                    synchronizers.reset()
                    synchronizers.next()
                    continue

                index = synchronizers.current_index
                try:
                    async with self._lock:
                        synchronizer: AsyncSynchronizer = synchronizers.current_builder.build(self._config)
                        self._active_synchronizer = synchronizer
                        if isinstance(synchronizer, DiagnosticSource) and self._diagnostic_accumulator is not None:
                            synchronizer.set_diagnostic_accumulator(self._diagnostic_accumulator)
                except Exception as e:
                    self._data_source_status_provider.update_status(
                        DataSourceState.INTERRUPTED,
                        DataSourceErrorInfo(DataSourceErrorKind.UNKNOWN, 0, time.time(), str(e)),
                    )
                    delay = synchronizers.park_current()
                    log.error("Failed to build synchronizer at index %d; backing off for %ds: %s", index, delay, e)
                    if await self._stop_event.wait(synchronizers.failover_delay()):
                        break
                    synchronizers.next()
                    continue

                log.info("Synchronizer %s (index %d) is starting", synchronizer.name, index)

                directive = await self._consume_synchronizer_results(synchronizer, set_on_ready, synchronizers)

                # Stop ends the synchronizer. That is not a failure, so the directive is ignored.
                if self._stop_event.is_set():
                    break

                if directive == ConditionDirective.FDV1:
                    # The fallback to FDv1 is in effect, so this selects the FDv1 fallback, if there is one.
                    synchronizers.next()
                elif directive == ConditionDirective.PARK:
                    self._park_current(synchronizers, synchronizer.name)
                    if await self._stop_event.wait(synchronizers.failover_delay()):
                        break
                    synchronizers.next()
                elif directive == ConditionDirective.RECOVER:
                    log.info("Recovery condition met, returning to first synchronizer")
                    synchronizers.reset()
                    synchronizers.next()
                elif directive == ConditionDirective.FDV1_FALLBACK_ENDED:
                    log.info("Fallback TTL elapsed, restarting FDv2 data sources")
                    synchronizers.reset()
                    synchronizers.next()
                elif directive == ConditionDirective.FALLBACK:
                    synchronizers.next()
                    log.info("Fallback condition met, moving to synchronizer at index %d", synchronizers.current_index)

        except Exception as e:
            log.error("Error in synchronizer loop: %s", e)
        finally:
            # Ensure we always set the ready event when exiting
            set_on_ready.set()
            async with self._lock:
                if self._active_synchronizer is not None:
                    try:
                        await self._active_synchronizer.stop()
                    except Exception as e:
                        log.error("Error stopping active data source: %s", e)
                self._active_synchronizer = None

    async def _consume_synchronizer_results(
        self,
        synchronizer: AsyncSynchronizer,
        set_on_ready: AsyncEvent,
        synchronizers: _SynchronizerList[AsyncSynchronizer],
    ) -> ConditionDirective:
        """
        Consume results from a synchronizer until a condition is met or it fails.

        :return: the ConditionDirective describing how to proceed
        """
        action_queue: AsyncQueue = AsyncQueue()
        state_age = _StateAgeTracker()
        timer = AsyncRepeatingTask.at_interval(
            label="AsyncFDv2-sync-cond-timer",
            interval=_CONDITION_CHECK_INTERVAL,
            initial_delay=_CONDITION_CHECK_INTERVAL,
            callable=lambda: action_queue.put("check")
        )

        async def reader():
            try:
                async for update in synchronizer.sync(self._store):
                    await action_queue.put(update)
            finally:
                await action_queue.put("quit")

        sync_reader: Optional[TaskHandle] = None

        try:
            timer.start()
            sync_reader = spawn_handle("AsyncFDv2-sync-reader", reader)

            while True:
                # Honor a stop request every iteration so a queue that always has
                # an item ready cannot starve the check.
                if self._stop_event.is_set():
                    return ConditionDirective.FALLBACK
                update = await action_queue.get()
                if isinstance(update, str):
                    if update == "quit":
                        break

                    if update == "check":
                        if synchronizers.maybe_end_fdv1_fallback():
                            return ConditionDirective.FDV1_FALLBACK_ENDED
                        # Check condition periodically
                        current_status = self._data_source_status_provider.status
                        seconds_in_state = state_age.seconds_in_state(current_status)
                        if synchronizers.has_more_preferred_eligible() and recovery_condition(current_status, seconds_in_state):
                            return ConditionDirective.RECOVER
                        if synchronizers.has_other_eligible() and fallback_condition(current_status, seconds_in_state):
                            return ConditionDirective.FALLBACK
                    continue

                log.info("Synchronizer %s update: %s", synchronizer.name, update.state)
                if self._stop_event.is_set():
                    return ConditionDirective.FALLBACK

                if update.reset_threshold_met:
                    synchronizers.reset_current_park_count()

                if update.state == DataSourceState.VALID:
                    self._record_environment_id(update.environment_id)

                # Handle the update
                if update.change_set is not None:
                    await self._store.apply(update.change_set, True)

                # Set ready event on first valid update
                if update.state == DataSourceState.VALID and not set_on_ready.is_set():
                    set_on_ready.set()

                # Update status. An OFF from a synchronizer is reported as INTERRUPTED.
                state = DataSourceState.INTERRUPTED if update.state == DataSourceState.OFF else update.state
                self._data_source_status_provider.update_status(state, update.error)

                # An OFF counts as an unexpected failure.
                unexpected = update.unexpected_failure or update.state == DataSourceState.OFF

                # Check if we should fall back to FDv1 immediately. fallback_to_fdv1
                # may ride along on a Valid update (payload + directive in the same
                # response), in which case the ChangeSet has already been applied
                # above before we hand off.
                if update.fallback_to_fdv1:
                    ttl = fdv1_fallback_ttl(update.fallback_ttl)
                    if synchronizers.is_current_fdv1_fallback():
                        # The FDv1 fallback is already running, so the directive only replaces the Fallback TTL.
                        synchronizers.extend_fdv1_fallback(ttl)
                        log.debug("FDv1 fallback requested again, retrying the configured synchronizers in %ds", ttl)
                    else:
                        if unexpected:
                            self._park_current(synchronizers, synchronizer.name)
                        synchronizers.fall_back_to_fdv1(ttl)
                        if synchronizers.has_fdv1_fallback():
                            log.warning("Falling back to FDv1 protocol, retrying the configured synchronizers in %ds", ttl)
                        else:
                            log.warning(
                                "Synchronizer requested FDv1 fallback but none configured, retrying the configured synchronizers in %ds",
                                ttl,
                            )
                            self._data_source_status_provider.update_status(
                                DataSourceState.INTERRUPTED,
                                self._data_source_status_provider.status.error,
                            )
                        return ConditionDirective.FDV1

                # An unexpected failure parks the synchronizer.
                if unexpected:
                    return ConditionDirective.PARK
        except Exception as e:
            log.error("Error consuming synchronizer results: %s", e)
            self._data_source_status_provider.update_status(
                DataSourceState.INTERRUPTED,
                DataSourceErrorInfo(DataSourceErrorKind.UNKNOWN, 0, time.time(), str(e)),
            )
            return ConditionDirective.PARK
        finally:
            timer.stop()
            if sync_reader is not None:
                sync_reader.cancel()

            # A failing stop must not end the synchronizer loop, so it is only logged.
            try:
                await synchronizer.stop()
            except Exception as e:
                log.error("Error stopping synchronizer %s: %s", synchronizer.name, e)
            if sync_reader is not None:
                await join_handle(sync_reader, 0.5)

        # The synchronizer ended on its own, which is an unexpected failure unless the data system is stopping.
        if not self._stop_event.is_set():
            self._data_source_status_provider.update_status(
                DataSourceState.INTERRUPTED,
                DataSourceErrorInfo(DataSourceErrorKind.UNKNOWN, 0, time.time(), "Synchronizer shut down unexpectedly"),
            )
        return ConditionDirective.PARK

    @property
    def environment_id(self) -> Optional[str]:
        """Get the environment ID reported by LaunchDarkly, if known."""
        return self._environment_id

    @property
    def store(self) -> AsyncReadOnlyStore:
        """
        Get the store for flag evaluation. When an override source is configured, this is the
        overlay that serves override entries in preference to LaunchDarkly data.
        """
        if self._overlay is not None:
            return self._overlay
        return self._store_view

    @property
    def override_layer(self) -> Optional[OverrideLayer]:
        return self._override_layer

    async def data_availability(self) -> DataAvailability:  # type: ignore[override]
        """Reports what form of data is currently available, awaiting the store's
        readiness so a persistent store populated by another process is recognized
        before a synchronizer supplies a basis. A persistent-store error is treated
        as no data: it is logged and reported as ``DEFAULTS`` rather than raised."""
        if self._store.selector().is_defined():
            return DataAvailability.REFRESHED
        if not self._configured_with_data_sources:
            return DataAvailability.CACHED
        try:
            ready = await self._store.is_ready()
        except Exception as e:
            log.warning("Error checking persistent store readiness: %s", e)
            return DataAvailability.DEFAULTS
        return DataAvailability.CACHED if ready else DataAvailability.DEFAULTS


__all__ = [
    'AsyncFDv2',
    'ConditionDirective',
    'DataSourceStatusProviderImpl',
    'DataStoreStatusProviderImpl',
]
