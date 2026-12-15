"""
Support classes shared by the sync and async FDv2 data system coordinators.

These are synchronous (thread-based) components used identically by both
``FDv2`` and ``AsyncFDv2``: status providers, and the condition directive
enum.
"""

import time
from copy import copy
from enum import Enum
from typing import Callable, Generic, List, Optional, Tuple, TypeVar

from ldclient.config import DataSourceBuilder
from ldclient.impl.datasystem import DataAvailability, DiagnosticAccumulator
from ldclient.impl.datasystem.store import _StoreBase
from ldclient.impl.listeners import Listeners
from ldclient.impl.retry import (
    EXTENDED_CEILING_DELAY,
    EXTENDED_INITIAL_DELAY,
    backoff_delay,
    jittered
)
from ldclient.impl.rwlock import ReadWriteLock
from ldclient.impl.util import log, monotonic_seconds
from ldclient.interfaces import (
    DataSourceErrorInfo,
    DataSourceState,
    DataSourceStatus,
    DataSourceStatusProvider,
    DataStoreStatus,
    DataStoreStatusProvider,
    FeatureStore
)

# The wait after a park before another synchronizer starts, in seconds, before jitter.
_FAILOVER_DELAY = 1.0


class DataSourceStatusProviderImpl(DataSourceStatusProvider):
    def __init__(self, listeners: Listeners):
        self.__listeners = listeners
        self.__status = DataSourceStatus(DataSourceState.INITIALIZING, time.time(), None)
        self.__lock = ReadWriteLock()

    @property
    def status(self) -> DataSourceStatus:
        with self.__lock.read():
            return self.__status

    def update_status(self, new_state: DataSourceState, new_error: Optional[DataSourceErrorInfo]):
        status_to_broadcast = None

        with self.__lock.write():
            old_status = self.__status

            if new_state == DataSourceState.INTERRUPTED and old_status.state == DataSourceState.INITIALIZING:
                new_state = DataSourceState.INITIALIZING

            if new_state == old_status.state and new_error is None:
                return

            new_since = self.__status.since if new_state == self.__status.state else time.time()
            new_error = self.__status.error if new_error is None else new_error

            self.__status = DataSourceStatus(new_state, new_since, new_error)

            status_to_broadcast = self.__status

        if status_to_broadcast is not None:
            self.__listeners.notify(status_to_broadcast)

    def add_listener(self, listener: Callable[[DataSourceStatus], None]):
        self.__listeners.add(listener)

    def remove_listener(self, listener: Callable[[DataSourceStatus], None]):
        self.__listeners.remove(listener)


class DataStoreStatusProviderImpl(DataStoreStatusProvider):
    def __init__(self, store: Optional[FeatureStore], listeners: Listeners):
        self.__store = store
        self.__listeners = listeners

        self.__lock = ReadWriteLock()
        self.__status = DataStoreStatus(True, False)

    def update_status(self, status: DataStoreStatus):
        """
        update_status is called from the data store to push a status update.
        """
        modified = False

        with self.__lock.write():
            if self.__status != status:
                self.__status = status
                modified = True

        if modified:
            self.__listeners.notify(status)

    @property
    def status(self) -> DataStoreStatus:
        with self.__lock.read():
            return copy(self.__status)

    def is_monitoring_enabled(self) -> bool:
        if self.__store is None:
            return False
        if hasattr(self.__store, "is_monitoring_enabled") is False:
            return False

        return self.__store.is_monitoring_enabled()  # type: ignore

    def add_listener(self, listener: Callable[[DataStoreStatus], None]):
        self.__listeners.add(listener)

    def remove_listener(self, listener: Callable[[DataStoreStatus], None]):
        self.__listeners.remove(listener)


class ConditionDirective(str, Enum):
    """
    ConditionDirective represents the possible directives that can be returned from a condition check.
    """

    PARK = "park"
    """
    PARK suggests that the current data source should be parked after an unexpected failure.
    """

    FALLBACK = "fallback"
    """
    FALLBACK suggests that this data source should be abandoned in favor of the next one.
    """

    RECOVER = "recover"
    """
    RECOVER suggests that we should try to return to the primary data source.
    """

    FDV1 = "fdv1"
    """
    FDV1 suggests that we should immediately fall back to the FDv1 Fallback Synchronizer.
    """


class _StateAgeTracker:
    """
    Measures how long the data source has been in its current state, on the
    monotonic timeline, by observing statuses as they are sampled.

    The identity key is ``(state, since)``: a real transition changes ``since``
    even when the state repeats (an interrupted-valid-interrupted flap between
    two samples), while a same-state error update preserves it, so a stream of
    error reports cannot keep resetting the measured age. ``since`` is used
    only for equality, never arithmetic, so wall-clock steps cannot distort
    the measurement.

    Ages are measured from first observation, so they under-count the true
    time in state by up to one sampling period.
    """

    def __init__(self) -> None:
        self.__key: Optional[Tuple[DataSourceState, float]] = None
        self.__observed_at = 0.0

    def seconds_in_state(self, status: DataSourceStatus) -> float:
        key = (status.state, status.since)
        if key != self.__key:
            self.__key = key
            self.__observed_at = monotonic_seconds()
        return monotonic_seconds() - self.__observed_at


def fallback_condition(status: DataSourceStatus, seconds_in_state: float) -> bool:
    """
    Determine if we should fallback to the next synchronizer in the list.
    This applies at any position in the synchronizers list.

    :param status: Current data source status
    :param seconds_in_state: monotonic seconds spent in ``status.state``, as
        measured by a :class:`_StateAgeTracker`
    :return: True if fallback condition is met
    """
    interrupted_at_runtime = (
        status.state == DataSourceState.INTERRUPTED
        and seconds_in_state > 60  # 1 minute
    )
    cannot_initialize = (
        status.state == DataSourceState.INITIALIZING
        and seconds_in_state > 10  # 10 seconds
    )

    return interrupted_at_runtime or cannot_initialize


def recovery_condition(status: DataSourceStatus, seconds_in_state: float) -> bool:
    """
    Determine if we should try to recover to the first (preferred) synchronizer.
    This only applies when not already at the first synchronizer (index > 0).

    :param status: Current data source status
    :param seconds_in_state: monotonic seconds spent in ``status.state``, as
        measured by a :class:`_StateAgeTracker`
    :return: True if recovery condition is met
    """
    healthy_for_too_long = (
        status.state == DataSourceState.VALID
        and seconds_in_state > 300  # 5 minutes
    )

    return healthy_for_too_long


T = TypeVar("T")


class _SynchronizerSlot(Generic[T]):
    """One configured synchronizer and its parking state."""

    def __init__(self, builder: DataSourceBuilder[T]):
        self.builder = builder
        # The monotonic time at which the synchronizer stops being parked, or None if it is not parked.
        self.unpark_time: Optional[float] = None
        # The number of unexpected failures since the synchronizer last met its reset threshold.
        self.park_count = 0


class _SynchronizerList(Generic[T]):
    """
    The configured synchronizers in preference order, their parking state, and which one is
    current. Use it from a single thread or task.
    """

    def __init__(self, builders: List[DataSourceBuilder[T]]):
        self._slots = [_SynchronizerSlot(builder) for builder in builders]
        # The index of the current synchronizer, or -1 if there is none.
        self._current = -1

    @property
    def current_index(self) -> int:
        """The index of the current synchronizer, or -1 if there is none."""
        return self._current

    @property
    def current_builder(self) -> DataSourceBuilder[T]:
        """The builder of the current synchronizer."""
        return self._slots[self._current].builder

    def reset(self) -> None:
        """Clears the current synchronizer, so that :meth:`next` selects the most-preferred eligible one."""
        self._current = -1

    def next(self) -> bool:
        """
        Makes the first eligible synchronizer after the current one current, wrapping around to
        the start of the list. Returns False, and clears the current synchronizer, if none is eligible.
        """
        self._unpark_expired()
        for offset in range(1, len(self._slots) + 1):
            index = (self._current + offset) % len(self._slots)
            if self._slots[index].unpark_time is None:
                self._current = index
                return True
        self._current = -1
        return False

    def park_current(self) -> float:
        """Parks the current synchronizer after an unexpected failure. Returns the delay until it unparks."""
        slot = self._slots[self._current]
        slot.park_count += 1
        delay = backoff_delay(EXTENDED_INITIAL_DELAY, EXTENDED_CEILING_DELAY, slot.park_count)
        slot.unpark_time = monotonic_seconds() + delay
        return delay

    def reset_current_park_count(self) -> None:
        """Clears the current synchronizer's park count, after it meets its reset threshold."""
        self._slots[self._current].park_count = 0

    def failover_delay(self) -> float:
        """Returns the jittered wait after a park before another synchronizer starts."""
        return jittered(_FAILOVER_DELAY)

    def earliest_unpark_time(self) -> float:
        """Returns the monotonic time of the earliest unpark. Call it only when every synchronizer is parked."""
        return min(slot.unpark_time for slot in self._slots if slot.unpark_time is not None)

    def has_more_preferred_eligible(self) -> bool:
        """Returns True if a synchronizer before the current one is eligible."""
        self._unpark_expired()
        return any(slot.unpark_time is None for slot in self._slots[:self._current])

    def has_other_eligible(self) -> bool:
        """Returns True if a synchronizer other than the current one is eligible."""
        self._unpark_expired()
        return any(slot.unpark_time is None for index, slot in enumerate(self._slots) if index != self._current)

    def _unpark_expired(self) -> None:
        """Clears the park of each synchronizer whose unpark time has passed."""
        now = monotonic_seconds()
        for index, slot in enumerate(self._slots):
            if slot.unpark_time is not None and now >= slot.unpark_time:
                slot.unpark_time = None
                log.info("Synchronizer at index %d is eligible to run again", index)


class _FDv2Base:
    """
    Common construction and read-only accessors for the FDv2 data system
    coordinators.

    This wires up the listeners, the store, and the status providers, and it
    reports data availability. Following the same split as
    :class:`ldclient.impl.datasystem.store._StoreBase`, this base holds only the
    shared, store-agnostic wiring. Subclasses own the config, supply the store
    through :meth:`_create_store`, configure the optional persistent store, react
    to persistent-store recovery through
    :meth:`_persistent_store_outage_recovery`, and add their own concurrency
    primitives and the loops that run initializers and synchronizers.
    """

    # Set by subclasses from their config; read by ``data_availability``.
    _configured_with_data_sources: bool

    def __init__(self) -> None:
        # Diagnostic accumulator provided by the client for streaming metrics.
        self._diagnostic_accumulator: Optional[DiagnosticAccumulator] = None

        # Set up event listeners.
        self._flag_change_listeners = Listeners()
        self._change_set_listeners = Listeners()
        self._data_store_listeners = Listeners()

        self._data_store_listeners.add(self._persistent_store_outage_recovery)

        # Create the store; the subclass supplies the concrete type.
        self._store = self._create_store(self._flag_change_listeners, self._change_set_listeners)

        # Status providers. A child that has a persistent store replaces the
        # data store provider with one that wraps it.
        self._data_source_status_provider = DataSourceStatusProviderImpl(Listeners())
        self._data_store_status_provider = DataStoreStatusProviderImpl(None, self._data_store_listeners)

    def _create_store(self, flag_change_listeners: Listeners, change_set_listeners: Listeners) -> _StoreBase:
        """Create and return the coordinator's store."""
        raise NotImplementedError

    def _persistent_store_outage_recovery(self, data_store_status: DataStoreStatus) -> None:
        """
        Monitor the data store status. If the store comes online and potentially
        has stale data, write the known state back to it.
        """
        raise NotImplementedError

    def set_diagnostic_accumulator(self, diagnostic_accumulator: DiagnosticAccumulator):
        """
        Sets the diagnostic accumulator for streaming initialization metrics.
        This should be called before start() to ensure metrics are collected.
        """
        self._diagnostic_accumulator = diagnostic_accumulator

    @property
    def data_source_status_provider(self) -> DataSourceStatusProvider:
        """Get the data source status provider."""
        return self._data_source_status_provider

    @property
    def data_store_status_provider(self) -> DataStoreStatusProvider:
        """Get the data store status provider."""
        return self._data_store_status_provider

    @property
    def flag_change_listeners(self) -> Listeners:
        """Get the collection of listeners for flag change events."""
        return self._flag_change_listeners

    @property
    def data_availability(self) -> DataAvailability:
        """Get the current data availability level."""
        if self._store.selector().is_defined():
            return DataAvailability.REFRESHED

        if not self._configured_with_data_sources:
            return DataAvailability.CACHED

        try:
            store_initialized = self._store.is_initialized()
        except Exception as e:
            log.error("Error checking persistent store readiness; treating data as unavailable: %s", e)
            return DataAvailability.DEFAULTS

        return DataAvailability.CACHED if store_initialized else DataAvailability.DEFAULTS

    @property
    def target_availability(self) -> DataAvailability:
        """Get the target data availability level based on configuration."""
        if self._configured_with_data_sources:
            return DataAvailability.REFRESHED

        return DataAvailability.CACHED


__all__ = [
    'ConditionDirective',
    'DataSourceStatusProviderImpl',
    'DataStoreStatusProviderImpl',
    'fallback_condition',
    'recovery_condition',
]
