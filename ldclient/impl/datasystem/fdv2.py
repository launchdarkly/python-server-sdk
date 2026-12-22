import time
from queue import Queue
from threading import Event, Thread, current_thread
from typing import Any, Callable, Dict, List, Mapping, Optional

from ldclient.config import Config, DataSourceBuilder, DataSystemConfig
from ldclient.feature_store import _FeatureStoreDataSetSorter
from ldclient.impl.datasystem import DataSystem, DiagnosticSource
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
from ldclient.impl.datasystem.store import Store, _decode
from ldclient.impl.listeners import Listeners
from ldclient.impl.overrides import (
    OverrideLayer,
    OverrideSinkImpl,
    OverrideStoreView
)
from ldclient.impl.repeating_task import RepeatingTask
from ldclient.impl.rwlock import ReadWriteLock
from ldclient.impl.util import (
    _Fail,
    fallback_directive_from_headers,
    log,
    monotonic_seconds
)
from ldclient.interfaces import (
    DataSourceErrorInfo,
    DataSourceErrorKind,
    DataSourceState,
    DataStoreMode,
    DataStoreStatus,
    FeatureStore,
    FlagChange,
    Initializer,
    OverrideSource,
    ReadOnlyStore,
    Synchronizer
)
from ldclient.versioned_data_kind import VersionedDataKind

# How often the fallback, recovery, and Fallback TTL deadlines are checked, in seconds.
_CONDITION_CHECK_INTERVAL = 10


class _ReadOnlyStoreView(ReadOnlyStore):
    """Read-only view of the data system store.

    Serves every read from the store's active store, so a held instance follows
    the swap from the persistent store to the in-memory store once it has data.
    Items that a custom persistent store keeps as raw dicts are decoded into
    model objects; items that are already models pass through unchanged.
    """

    def __init__(self, store: Store):
        self._store = store

    def get(self, kind: VersionedDataKind, key: str, callback: Callable[[Any], Any] = lambda x: x) -> Any:
        item = self._store.get_active_store().get(kind, key, lambda x: x)
        return callback(_decode(kind, item))

    def all(self, kind: VersionedDataKind, callback: Callable[[Any], Any] = lambda x: x) -> Any:
        items = self._store.get_active_store().all(kind, lambda x: x)
        return callback({key: _decode(kind, value) for key, value in items.items()})

    @property
    def initialized(self) -> bool:
        return self._store.is_initialized()


class _FeatureStoreClientWrapper(FeatureStore):
    """Provides additional behavior that the client requires before or after feature store operations.
    Currently this just means sorting the data set for init() and dealing with data store status listeners.
    """

    def __init__(self, store: FeatureStore, store_update_sink: DataStoreStatusProviderImpl):
        self.store = store
        self.__store_update_sink = store_update_sink
        self.__monitoring_enabled = self.is_monitoring_enabled()

        # Covers the following variables
        self.__lock = ReadWriteLock()
        self.__last_available = True
        self.__poller: Optional[RepeatingTask] = None
        self.__closed = False

    def init(self, all_data: Mapping[VersionedDataKind, Mapping[str, Dict[Any, Any]]]):
        return self.__wrapper(lambda: self.store.init(_FeatureStoreDataSetSorter.sort_all_collections(all_data)))

    def get(self, kind, key, callback):
        return self.__wrapper(lambda: self.store.get(kind, key, callback))

    def all(self, kind, callback):
        return self.__wrapper(lambda: self.store.all(kind, callback))

    def delete(self, kind, key, version):
        return self.__wrapper(lambda: self.store.delete(kind, key, version))

    def upsert(self, kind, item):
        return self.__wrapper(lambda: self.store.upsert(kind, item))

    @property
    def initialized(self) -> bool:
        return self.store.initialized

    def disable_cache(self) -> None:
        def _do_disable():
            try:
                inner = self.store
                if hasattr(inner, "disable_cache"):
                    inner.disable_cache()  # type: ignore[attr-defined]
            except Exception as e:
                log.warning("disable_cache failed on inner store: %s", e)

        self.__wrapper(_do_disable)

    def __wrapper(self, fn: Callable):
        try:
            return fn()
        except BaseException:
            if self.__monitoring_enabled:
                self.__update_availability(False)
            raise

    def __update_availability(self, available: bool):
        state_changed = False
        poller_to_stop = None
        task_to_start = None

        with self.__lock.write():
            if self.__closed:
                return
            if available == self.__last_available:
                return

            state_changed = True
            self.__last_available = available

            if available:
                poller_to_stop = self.__poller
                self.__poller = None
            elif self.__poller is None:
                task_to_start = RepeatingTask.at_interval("ldclient.check-availability", 0.5, 0, self.__check_availability)
                self.__poller = task_to_start

        if available:
            log.warning("Persistent store is available again")
        else:
            log.warning("Detected persistent store unavailability; updates will be cached until it recovers")

        status = DataStoreStatus(available, True)
        self.__store_update_sink.update_status(status)

        if poller_to_stop is not None:
            poller_to_stop.stop()

        if task_to_start is not None:
            task_to_start.start()

    def __check_availability(self):
        try:
            if self.store.is_available():
                self.__update_availability(True)
        except BaseException as e:
            log.error("Unexpected error from data store status function: %s", e)

    def is_monitoring_enabled(self) -> bool:
        """
        This methods determines whether the wrapped store can support enabling monitoring.

        The wrapped store must provide a monitoring_enabled method, which must
        be true. But this alone is not sufficient.

        Because this class wraps all interactions with a provided store, it can
        technically "monitor" any store. However, monitoring also requires that
        we notify listeners when the store is available again.

        We determine this by checking the store's `available?` method, so this
        is also a requirement for monitoring support.

        These extra checks won't be necessary once `available` becomes a part
        of the core interface requirements and this class no longer wraps every
        feature store.
        """

        if not hasattr(self.store, 'is_monitoring_enabled'):
            return False

        if not hasattr(self.store, 'is_available'):
            return False

        monitoring_enabled = getattr(self.store, 'is_monitoring_enabled')
        if not callable(monitoring_enabled):
            return False

        return monitoring_enabled()

    def close(self):
        """
        Close the wrapper and stop the repeating task poller if it's running.
        Also forwards the close call to the underlying store if it has a close method.
        """
        poller_to_stop = None

        with self.__lock.write():
            if self.__closed:
                return
            self.__closed = True
            poller_to_stop = self.__poller
            self.__poller = None

        if poller_to_stop is not None:
            poller_to_stop.stop()

        if hasattr(self.store, "close"):
            self.store.close()


class FDv2(_FDv2Base, DataSystem):
    """
    FDv2 is an implementation of the DataSystem interface that uses the Flag Delivery V2 protocol
    for obtaining and keeping data up-to-date. Additionally, it operates with an optional persistent
    store in read-only or read/write mode.
    """

    _store: Store

    def __init__(
        self,
        config: Config,
        data_system_config: DataSystemConfig,
    ):
        """
        Initialize a new FDv2 data system.

        :param config: the SDK configuration
        :param data_system_config: the data system configuration — initializers,
            synchronizers, and the optional persistent store
        """
        super().__init__()

        self._config = config
        self._data_system_config = data_system_config

        if config.payload_filter_key is not None:
            log.warning("Payload filtering is not supported with the FDv2 data system; the configured payload filter has no effect on FDv2 requests")

        self._synchronizers: List[DataSourceBuilder[Synchronizer]] = list(data_system_config.synchronizers) if data_system_config.synchronizers else []
        self._fdv1_fallback_synchronizer_builder = data_system_config.fdv1_fallback_synchronizer
        self._disabled = config.offline
        self._configured_with_data_sources = (
            (data_system_config.initializers is not None and len(data_system_config.initializers) > 0)
            or len(self._synchronizers) > 0
        )

        if data_system_config.data_store is not None:
            self._data_store_status_provider = DataStoreStatusProviderImpl(data_system_config.data_store, self._data_store_listeners)
            writable = data_system_config.data_store_mode == DataStoreMode.READ_WRITE
            wrapper = _FeatureStoreClientWrapper(data_system_config.data_store, self._data_store_status_provider)
            self._store.with_persistence(wrapper, writable, self._data_store_status_provider)

        # Threading
        self._stop_event = Event()
        self._lock = ReadWriteLock()
        self._active_synchronizer: Optional[Synchronizer] = None
        self._active_initializer: Optional[Initializer] = None
        self._active_action_queue: Optional[Queue] = None
        self._threads: List[Thread] = []
        self._environment_id: Optional[str] = None

        self._store_view = _ReadOnlyStoreView(self._store)

        # The following are set only when an override source is configured. The layer holds the
        # override entries. The overlay serves them in preference to the store's data at the
        # store read boundary. The source populates the layer at runtime. The override system
        # has no effect on initialization status or data availability. Building the source
        # here makes an invalid source configuration a construction error, like any other
        # invalid component configuration.
        self._override_source: Optional[OverrideSource] = None
        self._override_layer: Optional[OverrideLayer] = None
        self._override_sink: Optional[OverrideSinkImpl] = None
        self._overlay: Optional[OverrideStoreView] = None
        if data_system_config.override_source is not None and not self._disabled:
            self._override_source = data_system_config.override_source.build(config)
            self._override_layer = OverrideLayer()
            self._overlay = OverrideStoreView(self._store_view, self._override_layer)
            # A LaunchDarkly change to a flag or segment that an override entry depends on
            # must notify that entry's flag as well. The store reaches those entries through
            # the layer's dependency graph.
            self._store.set_external_dependencies(self._override_layer)
        elif data_system_config.override_source is not None:
            log.warning("Offline mode is enabled; the override source is not started and no overrides are served")

    def _create_store(self, flag_change_listeners: Listeners, change_set_listeners: Listeners) -> Store:
        return Store(flag_change_listeners, change_set_listeners)

    def _persistent_store_outage_recovery(self, data_store_status: DataStoreStatus) -> None:
        """
        Monitor the data store status. If the store comes online and
        potentially has stale data, we should write our known state to it.
        """
        if not data_store_status.available:
            return

        if not data_store_status.stale:
            return

        err = self._store.commit()
        if err is not None:
            log.error("Failed to reinitialize data store", exc_info=err)

    def start(self, set_on_ready: Event):
        """
        Start the FDv2 data system.

        :param set_on_ready: Event to set when the system is ready or has failed
        """
        if self._disabled:
            log.warning("Data system is disabled, SDK will return application-defined default values")
            set_on_ready.set()
            return

        self._stop_event.clear()

        if self._override_source is not None and self._override_layer is not None:
            # The source starts before the main thread, so a source that loads synchronously
            # has its overrides in place before the client begins evaluating.
            self._override_sink = OverrideSinkImpl(
                self._override_layer,
                self._store_view,
                lambda key: self._flag_change_listeners.notify(FlagChange(key)),
                self._flag_change_listeners.has_listeners,
            )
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

        # Start the main coordination thread
        main_thread = Thread(
            target=self._run_main_loop,
            args=(set_on_ready,),
            name="FDv2-main",
            daemon=True
        )
        main_thread.start()
        self._threads.append(main_thread)

    def stop(self):
        """Stop the FDv2 data system and all associated threads."""
        if self._override_source is not None:
            # The sink stops accepting snapshots first, so a snapshot that the source supplies
            # while it shuts down cannot update the layer or notify listeners.
            if self._override_sink is not None:
                self._override_sink.close()
            self._close_override_source("Unable to close the override source")

        self._stop_event.set()

        with self._lock.write():
            # An initializer can match the protocol without the stop method.
            stop_initializer = getattr(self._active_initializer, "stop", None)
            if stop_initializer is not None:
                try:
                    stop_initializer()
                except Exception as e:
                    log.error("Error stopping active initializer: %s", e)
            if self._active_synchronizer is not None:
                try:
                    self._active_synchronizer.stop()
                except Exception as e:
                    log.error("Error stopping active data source: %s", e)
            # Wakes the consumer, which waits on this queue, so it sees the stop event now.
            if self._active_action_queue is not None:
                self._active_action_queue.put("stop")

        # Wait for all threads to complete. A listener can call stop on one of these threads,
        # and a thread cannot join itself. That thread sees the stop event and exits on its own.
        for thread in self._threads:
            if thread is current_thread():
                continue
            if thread.is_alive():
                thread.join(timeout=5.0)  # 5 second timeout
                if thread.is_alive():
                    log.warning("Thread %s did not terminate in time", thread.name)

        # The data source stops here, whichever synchronizer was active.
        self._data_source_status_provider.update_status(
            DataSourceState.OFF, self._data_source_status_provider.status.error
        )

        # Close the store
        self._store.close()

    def _run_main_loop(self, set_on_ready: Event):
        """Main coordination loop that manages initializers and synchronizers."""
        try:
            self._data_source_status_provider.update_status(
                DataSourceState.INITIALIZING, None
            )

            # Run initializers first
            fallback_ttl = self._run_initializers(set_on_ready)

            # Stop can interrupt an initializer. The synchronizers then do not start.
            if self._stop_event.is_set():
                return

            # Run synchronizers
            self._run_synchronizers(set_on_ready, fallback_ttl)

        except Exception as e:
            log.error("Error in FDv2 main loop: %s", e)
            # Ensure ready event is set even on error
            if not set_on_ready.is_set():
                set_on_ready.set()

    def _run_initializers(self, set_on_ready: Event) -> Optional[float]:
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

                # Stop sets the stop event before it takes the lock. So stop either sees this
                # initializer and stops it, or this check sees the stop event.
                with self._lock.write():
                    if self._stop_event.is_set():
                        return None
                    self._active_initializer = initializer
                try:
                    basis_result = initializer.fetch(self._store)
                finally:
                    with self._lock.write():
                        self._active_initializer = None

                if self._stop_event.is_set():
                    return None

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
                self._store.apply(basis.change_set, basis.persist)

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

    def _run_synchronizers(self, set_on_ready: Event, fallback_ttl: Optional[float]):
        """Run synchronizers to keep data up-to-date."""
        # The FDv1 fallback only stands in for configured FDv2 synchronizers. With none
        # configured, an initializer's FDv1 Fallback Directive does not start it.
        if len(self._synchronizers) == 0:
            if fallback_ttl is not None:
                log.warning("Initializer requested FDv1 fallback, but no FDv2 synchronizer is configured; not falling back")
            set_on_ready.set()
            return

        def synchronizer_loop(self: 'FDv2'):
            try:
                synchronizers: _SynchronizerList[Synchronizer] = _SynchronizerList(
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
                        if self._stop_event.wait(max(delay, 0)):
                            break
                        if synchronizers.maybe_end_fdv1_fallback():
                            log.info("Fallback TTL elapsed, restarting FDv2 data sources")
                        # Select the most-preferred eligible synchronizer.
                        synchronizers.reset()
                        synchronizers.next()
                        continue

                    index = synchronizers.current_index
                    try:
                        # Stop sets the stop event before it takes the lock. So stop either sees this
                        # synchronizer and stops it, or this check sees the stop event.
                        with self._lock.write():
                            if self._stop_event.is_set():
                                break
                            synchronizer: Synchronizer = synchronizers.current_builder.build(self._config)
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
                        if self._stop_event.wait(synchronizers.failover_delay()):
                            break
                        synchronizers.next()
                        continue

                    log.info("Synchronizer %s (index %d) is starting", synchronizer.name, index)

                    directive = self._consume_synchronizer_results(synchronizer, set_on_ready, synchronizers)

                    # Stop ends the synchronizer. That is not a failure, so the directive is ignored.
                    if self._stop_event.is_set():
                        break

                    if directive == ConditionDirective.FDV1:
                        # The fallback to FDv1 is in effect, so this selects the FDv1 fallback, if there is one.
                        synchronizers.next()
                    elif directive == ConditionDirective.PARK:
                        self._park_current(synchronizers, synchronizer.name)
                        if self._stop_event.wait(synchronizers.failover_delay()):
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
                with self._lock.write():
                    if self._active_synchronizer is not None:
                        try:
                            self._active_synchronizer.stop()
                        except Exception as e:
                            log.error("Error stopping active data source: %s", e)
                    self._active_synchronizer = None

        sync_thread = Thread(
            target=synchronizer_loop,
            name="FDv2-synchronizers",
            args=(self,),
            daemon=True
        )
        sync_thread.start()
        self._threads.append(sync_thread)

    def _consume_synchronizer_results(
        self,
        synchronizer: Synchronizer,
        set_on_ready: Event,
        synchronizers: _SynchronizerList[Synchronizer],
    ) -> ConditionDirective:
        """
        Consume results from a synchronizer until a condition is met or it fails.

        :return: the ConditionDirective describing how to proceed
        """
        action_queue: Queue = Queue()
        state_age = _StateAgeTracker()
        timer = RepeatingTask.at_interval(
            label="FDv2-sync-cond-timer",
            interval=_CONDITION_CHECK_INTERVAL,
            initial_delay=_CONDITION_CHECK_INTERVAL,
            callable=lambda: action_queue.put("check")
        )

        def reader(self: 'FDv2'):
            try:
                for update in synchronizer.sync(self._store):
                    action_queue.put(update)
            finally:
                action_queue.put("quit")

        sync_reader = Thread(
            target=reader,
            name="FDv2-sync-reader",
            args=(self,),
            daemon=True
        )

        # Stop sets the stop event before it takes the lock. So stop either sees this queue
        # and wakes the consumer, or this check sees the stop event.
        with self._lock.write():
            if self._stop_event.is_set():
                return ConditionDirective.FALLBACK
            self._active_action_queue = action_queue

        try:
            timer.start()
            sync_reader.start()

            while True:
                update = action_queue.get(True)
                # Honor a stop request on every item, so a synchronizer that stop does not end
                # cannot hold this thread. Stop puts an item on the queue to wake it.
                if self._stop_event.is_set():
                    return ConditionDirective.FALLBACK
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

                if update.reset_threshold_met:
                    synchronizers.reset_current_park_count()

                if update.state == DataSourceState.VALID:
                    self._record_environment_id(update.environment_id)

                # Handle the update
                if update.change_set is not None:
                    self._store.apply(update.change_set, True)

                # Set ready event on first valid update
                if update.state == DataSourceState.VALID and not set_on_ready.is_set():
                    set_on_ready.set()

                # A listener can stop the data system while apply notifies it. Stop sets the
                # status to OFF, so this update must not replace it.
                if self._stop_event.is_set():
                    return ConditionDirective.FALLBACK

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
            with self._lock.write():
                self._active_action_queue = None
            # A failing stop must not end the synchronizer loop, so it is only logged.
            try:
                synchronizer.stop()
            except Exception as e:
                log.error("Error stopping synchronizer %s: %s", synchronizer.name, e)
            timer.stop()

            sync_reader.join(0.5)

        # The synchronizer ended on its own, which is an unexpected failure unless the data system is stopping.
        if not self._stop_event.is_set():
            self._data_source_status_provider.update_status(
                DataSourceState.INTERRUPTED,
                DataSourceErrorInfo(DataSourceErrorKind.UNKNOWN, 0, time.time(), "Synchronizer shut down unexpectedly"),
            )
        return ConditionDirective.PARK

    def _record_environment_id(self, environment_id: Optional[str]):
        if not isinstance(environment_id, str) or environment_id == '':
            return

        with self._lock.write():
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

    @property
    def environment_id(self) -> Optional[str]:
        """Get the environment ID reported by LaunchDarkly, if known."""
        with self._lock.read():
            return self._environment_id

    @property
    def store(self) -> ReadOnlyStore:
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


__all__ = [
    'ConditionDirective',
    'DataSourceStatusProviderImpl',
    'DataStoreStatusProviderImpl',
    'FDv2',
]
