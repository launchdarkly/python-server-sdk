# pylint: disable=missing-docstring

import logging
import os
import tempfile
import time
from contextlib import contextmanager
from itertools import chain, repeat
from threading import Event, Thread, Timer, current_thread
from typing import List, Union

import pytest
from mock import Mock

from ldclient.config import (
    Config,
    DataSourceBuilder,
    DataSourceBuilderConfig,
    DataSystemConfig
)
from ldclient.datasystem import file_ds_builder
from ldclient.feature_store import InMemoryFeatureStore
from ldclient.impl.datasourcev2.polling import PollingDataSource
from ldclient.impl.datasourcev2.polling_common import PollingResponse
from ldclient.impl.datasystem import DataAvailability, fdv2_common
from ldclient.impl.datasystem.fdv2 import FDv2
from ldclient.impl.rwlock import ReadWriteLock
from ldclient.impl.util import (
    _LD_ENVID_HEADER,
    _LD_FD_FALLBACK_HEADER,
    _LD_FD_FALLBACK_TTL_HEADER,
    UnsuccessfulResponseException,
    _Fail,
    _Success
)
from ldclient.integrations.test_datav2 import TestDataV2
from ldclient.interfaces import (
    Basis,
    BasisResult,
    ChangeSetBuilder,
    DataSourceState,
    DataSourceStatus,
    FlagChange,
    Initializer,
    IntentCode,
    ObjectKind,
    Selector,
    SelectorStore,
    Synchronizer,
    Update
)
from ldclient.testing.impl.datasourcev2.test_polling_synchronizer import (
    ListBasedRequester
)
from ldclient.testing.test_util import no_retry_jitter
from ldclient.versioned_data_kind import FEATURES


class MockDataSourceBuilder(DataSourceBuilder):  # pylint: disable=too-few-public-methods
    """A simple wrapper to turn a mock Synchronizer into a DataSourceBuilder."""

    def __init__(self, mock_synchronizer: Synchronizer):
        self._mock = mock_synchronizer

    def build(self, config: DataSourceBuilderConfig) -> Synchronizer:  # pylint: disable=unused-argument
        return self._mock


class _StaticInitializer(Initializer):
    """A test initializer that returns a fixed BasisResult."""

    def __init__(self, name: str, result: BasisResult):
        self._name = name
        self._result = result

    @property
    def name(self) -> str:
        return self._name

    def fetch(self, ss: SelectorStore) -> BasisResult:  # pylint: disable=unused-argument
        return self._result


class _InitializerBuilder(DataSourceBuilder):  # pylint: disable=too-few-public-methods
    """Wraps a static Initializer as a DataSourceBuilder."""

    def __init__(self, initializer: Initializer):
        self._initializer = initializer

    def build(self, config: DataSourceBuilderConfig) -> Initializer:  # pylint: disable=unused-argument
        return self._initializer


class _ScriptedSynchronizer(Synchronizer):
    """A test synchronizer that yields fixed updates, then waits until it is stopped."""

    def __init__(self, updates: List[Update]):
        self._updates = updates
        self._stopped = Event()

    @property
    def name(self) -> str:
        return "scripted"

    def sync(self, _: SelectorStore):
        yield from self._updates
        self._stopped.wait()

    def stop(self):
        self._stopped.set()


class _ScriptedBuilder(DataSourceBuilder):
    """Builds a synchronizer from each list of updates or exception, repeating the last as many times as needed."""

    def __init__(self, scripts: List[Union[List[Update], Exception]]):
        self._scripts = scripts
        self.build_count = 0

    def build(self, _: DataSourceBuilderConfig) -> Synchronizer:
        script = self._scripts[min(self.build_count, len(self._scripts) - 1)]
        self.build_count += 1
        if isinstance(script, Exception):
            raise script
        return _ScriptedSynchronizer(script)


class _FailingStopSynchronizer(_ScriptedSynchronizer):
    """A scripted synchronizer whose stop raises after it ends the sync."""

    def stop(self):
        super().stop()
        raise RuntimeError("stop failed")


class _SequenceBuilder(DataSourceBuilder):
    """Builds each synchronizer in turn, repeating the last as many times as needed."""

    def __init__(self, synchronizers: List[Synchronizer]):
        self._synchronizers = synchronizers
        self.build_count = 0

    def build(self, _: DataSourceBuilderConfig) -> Synchronizer:
        synchronizer = self._synchronizers[min(self.build_count, len(self._synchronizers) - 1)]
        self.build_count += 1
        return synchronizer


@pytest.fixture
def short_park_delays(monkeypatch):
    """Shortens the park delay to 200 ms and the failover delay to 10 ms, with no jitter."""
    monkeypatch.setattr(fdv2_common, "EXTENDED_INITIAL_DELAY", 0.2)
    monkeypatch.setattr(fdv2_common, "EXTENDED_CEILING_DELAY", 0.2)
    monkeypatch.setattr(fdv2_common, "_FAILOVER_DELAY", 0.01)
    with no_retry_jitter():
        yield


@pytest.fixture
def short_fallback_ttl(monkeypatch):
    """Shortens the default Fallback TTL to 200 ms, with no jitter."""
    monkeypatch.setattr(fdv2_common, "_FDV1_FALLBACK_TTL", 0.2)
    with no_retry_jitter():
        yield


class _SteppingClock:
    """Stands in for monotonic_seconds, moving ``step`` seconds forward on every read."""

    def __init__(self, step: float):
        self.now = 1000.0
        self.step = step

    def __call__(self) -> float:
        self.now += self.step
        return self.now


@pytest.mark.parametrize("with_flag", [False, True])
def test_selectorless_initializer_signals_ready_after_exhaustion(with_flag):
    ready = Event()
    failed_poll_called = Event()
    stopped = Event()
    builder = ChangeSetBuilder()
    builder.start(IntentCode.TRANSFER_FULL)
    if with_flag:
        builder.add_put(ObjectKind.FLAG, "flag", 1, {"key": "flag", "version": 1})
    basis = Basis(builder.finish(Selector.no_selector()), False, None)
    poll = _StaticInitializer("selectorless-poll", _Success(value=basis))

    class FailingPoll(_StaticInitializer):
        def fetch(self, ss):
            assert not ready.is_set()
            failed_poll_called.set()
            return super().fetch(ss)

    failed_poll = FailingPoll("failing-poll", _Fail(error="poll failed", exception=None))

    def never_responds(ss):
        stopped.wait()
        yield from ()

    synchronizer = Mock(spec=Synchronizer)
    synchronizer.name = "pending-synchronizer"
    synchronizer.sync.side_effect = never_responds
    synchronizer.stop.side_effect = stopped.set
    data_system = FDv2(Config(sdk_key="dummy"), DataSystemConfig(
        initializers=[_InitializerBuilder(poll), _InitializerBuilder(failed_poll)],
        synchronizers=[MockDataSourceBuilder(synchronizer)],
    ))
    data_system.start(ready)
    try:
        assert ready.wait(1), "Selectorless initializer data did not signal readiness at exhaustion"
        assert failed_poll_called.is_set()
        assert data_system._store.is_initialized()
    finally:
        data_system.stop()


def test_initializer_exhaustion_does_not_signal_ready_from_persistent_data():
    persistent_store = InMemoryFeatureStore()
    persistent_store.init({FEATURES: {}})
    failed_poll = _StaticInitializer("failing-poll", _Fail(error="poll failed", exception=None))
    data_system = FDv2(Config(sdk_key="dummy"), DataSystemConfig(
        initializers=[_InitializerBuilder(failed_poll)],
        synchronizers=[],
        data_store=persistent_store,
    ))
    ready = Event()
    try:
        data_system._run_initializers(ready)
        assert data_system._store.is_initialized()
        assert not data_system._store.is_memory_initialized()
        assert not ready.is_set()
    finally:
        data_system.stop()


def test_two_phase_init():
    td_initializer = TestDataV2.data_source()
    td_initializer.update(td_initializer.flag("feature-flag").on(True))

    td_synchronizer = TestDataV2.data_source()
    # Set this to true, and then to false to ensure the version number exceeded
    # the initializer version number. Otherwise, they start as the same version
    # and the latest value is ignored.
    td_synchronizer.update(td_initializer.flag("feature-flag").on(True))
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(False))
    data_system_config = DataSystemConfig(
        initializers=[td_initializer.builder],
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    initialized = Event()
    modified = Event()
    changes: List[FlagChange] = []
    count = 0

    def listener(flag_change: FlagChange):
        nonlocal count, changes
        count += 1
        changes.append(flag_change)

        if count == 2:
            initialized.set()
        if count == 3:
            modified.set()

    fdv2.flag_change_listeners.add(listener)

    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"
    assert initialized.wait(1), "Flag change listener was not called in time"

    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))
    assert modified.wait(1), "Flag change listener was not called in time"
    assert len(changes) == 3
    assert changes[0].key == "feature-flag"
    assert changes[1].key == "feature-flag"
    assert changes[2].key == "feature-flag"


def test_can_stop_fdv2():
    td = TestDataV2.data_source()
    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[td.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    changed = Event()
    changes: List[FlagChange] = []

    def listener(flag_change: FlagChange):
        changes.append(flag_change)
        changed.set()

    fdv2.flag_change_listeners.add(listener)

    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    fdv2.stop()

    td.update(td.flag("feature-flag").on(False))
    assert changed.wait(1) is False, "Flag change listener was erroneously called"
    assert len(changes) == 0


def test_fdv2_can_be_stopped_from_a_flag_change_listener():
    td = TestDataV2.data_source()
    td.update(td.flag("feature-flag").on(True))
    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[td.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    stopped = Event()
    errors: List[Exception] = []

    def listener(flag_change: FlagChange):
        try:
            fdv2.stop()
        except Exception as e:
            errors.append(e)
        finally:
            stopped.set()

    fdv2.flag_change_listeners.add(listener)

    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    td.update(td.flag("feature-flag").on(False))
    assert stopped.wait(1), "Flag change listener was not called in time"
    assert errors == []

    for thread in fdv2._threads:
        thread.join(timeout=1)
        assert not thread.is_alive(), "Thread %s did not exit" % thread.name


@pytest.mark.parametrize("synchronizer_count", [1, 2])
def test_stop_reports_off_without_a_synchronizer_failure_warning(caplog, synchronizer_count):
    td = TestDataV2.data_source()
    fdv2 = FDv2(
        Config(sdk_key="dummy"),
        DataSystemConfig(initializers=None, synchronizers=[td.builder] * synchronizer_count),
    )
    set_on_ready = Event()
    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    fdv2.stop()

    assert fdv2.data_source_status_provider.status.state == DataSourceState.OFF
    # Stop ends the synchronizer. That is not a failure, so it is not reported.
    assert not any(record.levelno >= logging.WARNING for record in caplog.records)


def test_fdv2_data_availability_is_refreshed_with_data():
    td = TestDataV2.data_source()
    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[td.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    assert fdv2.data_availability.at_least(DataAvailability.REFRESHED)
    assert fdv2.target_availability.at_least(DataAvailability.REFRESHED)


def test_fdv2_fallsback_to_secondary_synchronizer(short_park_delays):
    mock: Synchronizer = Mock()
    mock.sync.return_value = iter([])  # Empty iterator to simulate no data
    td = TestDataV2.data_source()
    td.update(td.flag("feature-flag").on(True))
    data_system_config = DataSystemConfig(
        initializers=[td.builder],
        synchronizers=[MockDataSourceBuilder(mock), td.builder],  # Primary fails, secondary succeeds
    )

    changed = Event()
    changes: List[FlagChange] = []
    count = 0

    def listener(flag_change: FlagChange):
        nonlocal count, changes
        count += 1
        changes.append(flag_change)

        if count == 2:
            changed.set()

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.flag_change_listeners.add(listener)
    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    td.update(td.flag("feature-flag").on(False))
    assert changed.wait(1), "Flag change listener was not called in time"
    assert len(changes) == 2
    assert changes[0].key == "feature-flag"
    assert changes[1].key == "feature-flag"


def test_fdv2_restarts_a_parked_synchronizer(short_park_delays):
    unexpected = Update(state=DataSourceState.INTERRUPTED, unexpected_failure=True)
    primary = _ScriptedBuilder([
        # The first run reports an unexpected failure.
        [unexpected],
        # The run after the park delivers a flag.
        [Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("restarted-flag", False).change_set)],
    ])
    # Every run of the fallback reports an unexpected failure.
    fallback = _ScriptedBuilder([[unexpected]])
    td = TestDataV2.data_source()
    td.update(td.flag("feature-flag").on(True))
    fdv2 = FDv2(Config(sdk_key="dummy"), DataSystemConfig(initializers=[td.builder], synchronizers=[primary, fallback]))

    states: List[DataSourceState] = []
    fdv2.data_source_status_provider.add_listener(lambda status: states.append(status.state))
    restarted = Event()

    def listener(flag_change: FlagChange):
        if flag_change.key == "restarted-flag":
            restarted.set()

    fdv2.flag_change_listeners.add(listener)

    # Start the data system and wait for the primary to run again after both synchronizers are parked.
    fdv2.start(Event())
    assert restarted.wait(2), "The parked primary synchronizer did not run again"

    # Each synchronizer failed once before the primary ran again.
    assert primary.build_count == 2
    assert fallback.build_count == 1

    # The data system never reported OFF.
    assert DataSourceState.OFF not in states
    fdv2.stop()


def test_fdv2_parks_a_synchronizer_that_fails_to_build(short_park_delays):
    builder = _ScriptedBuilder([
        # The first build fails.
        RuntimeError("build failed"),
        # The build after the park delivers a flag.
        [Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("built-flag", False).change_set)],
    ])
    fdv2 = FDv2(Config(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[builder]))
    statuses: List[DataSourceStatus] = []
    fdv2.data_source_status_provider.add_listener(statuses.append)
    flag_seen = Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system with a synchronizer whose first build fails.
    fdv2.start(Event())

    # The synchronizer is built again after its park delay and delivers its flag.
    assert flag_seen.wait(2), "The synchronizer was not built again after it failed to build"
    assert builder.build_count == 2

    # The status reported the build error.
    assert any(status.error is not None and "build failed" in status.error.message for status in statuses)

    fdv2.stop()


def test_fdv2_keeps_running_when_a_synchronizer_stop_raises(short_park_delays):
    builder = _SequenceBuilder([
        # The first run reports an unexpected failure, and stopping it raises.
        _FailingStopSynchronizer([Update(state=DataSourceState.INTERRUPTED, unexpected_failure=True)]),
        # The run after the park delivers a flag.
        _ScriptedSynchronizer([Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("restarted-flag", False).change_set)]),
    ])
    fdv2 = FDv2(Config(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[builder]))
    valid = Event()
    fdv2.data_source_status_provider.add_listener(lambda status: valid.set() if status.state == DataSourceState.VALID else None)

    # Start the data system with a synchronizer whose stop raises.
    fdv2.start(Event())

    # The synchronizer is parked and built again, and the second run reports VALID.
    assert valid.wait(2), "The synchronizer loop ended when a synchronizer's stop raised"
    assert builder.build_count == 2

    fdv2.stop()


def test_fdv2_reset_threshold_resets_the_park_delay(monkeypatch):
    # The park delay starts at 50 ms and doubles with each park, up to the default ceiling.
    monkeypatch.setattr(fdv2_common, "EXTENDED_INITIAL_DELAY", 0.05)
    monkeypatch.setattr(fdv2_common, "_FAILOVER_DELAY", 0.01)
    # Each of the first six runs meets its reset threshold, then reports an unexpected failure.
    failing_run = [
        Update(state=DataSourceState.VALID, reset_threshold_met=True),
        Update(state=DataSourceState.INTERRUPTED, unexpected_failure=True),
    ]
    builder = _ScriptedBuilder([failing_run] * 6 + [
        # The seventh run delivers a flag.
        [Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("restarted-flag", False).change_set)],
    ])
    fdv2 = FDv2(Config(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[builder]))
    flag_seen = Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the seventh run.
    with no_retry_jitter():
        fdv2.start(Event())
        # Each park lasts 50 ms. Without the resets, the six parks would last over 3 seconds.
        assert flag_seen.wait(2), "The park delay was not reset"

    # The synchronizer ran seven times.
    assert builder.build_count == 7
    fdv2.stop()


def test_fdv2_falls_back_to_fdv1_on_polling_error_with_header():
    """
    Test that FDv2 falls back to FDv1 when polling receives an error response
    with the X-LD-FD-Fallback: true header.
    """
    # Create a mock primary synchronizer that signals FDv1 fallback
    mock_primary: Synchronizer = Mock()
    mock_primary.name = "mock-primary"
    mock_primary.stop = Mock()

    # Simulate a synchronizer that yields an OFF state with fallback_to_fdv1=True
    mock_primary.sync.return_value = iter([
        Update(
            state=DataSourceState.OFF,
            fallback_to_fdv1=True
        )
    ])

    # Create FDv1 fallback data source with actual data
    td_fdv1 = TestDataV2.data_source()
    td_fdv1.update(td_fdv1.flag("fdv1-flag").on(True))

    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[MockDataSourceBuilder(mock_primary)],
        fdv1_fallback_synchronizer=td_fdv1.builder,
    )

    changed = Event()
    changes: List[FlagChange] = []

    def listener(flag_change: FlagChange):
        changes.append(flag_change)
        changed.set()

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.flag_change_listeners.add(listener)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # Update flag in FDv1 data source to verify it's being used
    td_fdv1.update(td_fdv1.flag("fdv1-flag").on(False))
    assert changed.wait(1), "Flag change listener was not called in time"

    # Verify we got flag changes from FDv1
    assert len(changes) > 0
    assert any(c.key == "fdv1-flag" for c in changes)


def test_fdv2_falls_back_to_fdv1_on_polling_success_with_header():
    """
    Test that FDv2 falls back to FDv1 when polling receives a successful response
    with the X-LD-FD-Fallback: true header.
    """
    # Create a mock primary synchronizer that yields valid data but signals fallback
    mock_primary: Synchronizer = Mock()
    mock_primary.name = "mock-primary"
    mock_primary.stop = Mock()

    mock_primary.sync.return_value = iter([
        Update(
            state=DataSourceState.VALID,
            fallback_to_fdv1=True
        )
    ])

    # Create FDv1 fallback data source
    td_fdv1 = TestDataV2.data_source()
    td_fdv1.update(td_fdv1.flag("fdv1-fallback-flag").on(True))

    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[MockDataSourceBuilder(mock_primary)],
        fdv1_fallback_synchronizer=td_fdv1.builder,
    )

    changed = Event()
    changes: List[FlagChange] = []

    def listener(flag_change: FlagChange):
        changes.append(flag_change)
        if flag_change.key == "fdv1-update-flag":
            changed.set()

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.flag_change_listeners.add(listener)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # Update a different flag than the one in initial data to verify FDv1 is
    # actively processing updates (not just init)
    td_fdv1.update(td_fdv1.flag("fdv1-update-flag").on(True))
    assert changed.wait(2), "Flag change listener was not called in time"

    assert any(c.key == "fdv1-update-flag" for c in changes)


def test_fdv2_falls_back_to_fdv1_with_initializer():
    """
    Test that FDv2 falls back to FDv1 even when initialized with data,
    and that the FDv1 data replaces the initialized data.
    """
    # Initialize with some data
    td_initializer = TestDataV2.data_source()
    td_initializer.update(td_initializer.flag("initial-flag").on(True))

    # Create mock primary that signals fallback
    mock_primary: Synchronizer = Mock()
    mock_primary.name = "mock-primary"
    mock_primary.stop = Mock()

    mock_primary.sync.return_value = iter([
        Update(
            state=DataSourceState.OFF,
            fallback_to_fdv1=True
        )
    ])

    # Create FDv1 fallback with different data
    td_fdv1 = TestDataV2.data_source()
    td_fdv1.update(td_fdv1.flag("fdv1-replacement-flag").on(True))

    data_system_config = DataSystemConfig(
        initializers=[td_initializer.builder],
        synchronizers=[MockDataSourceBuilder(mock_primary)],
        fdv1_fallback_synchronizer=td_fdv1.builder,
    )

    changed = Event()
    changes: List[FlagChange] = []

    def listener(flag_change: FlagChange):
        changes.append(flag_change)
        if len(changes) >= 2:
            changed.set()

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.flag_change_listeners.add(listener)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"
    assert changed.wait(2), "Expected flag changes for both initial and fdv1 flags"

    # Verify we got changes for both flags
    flag_keys = [c.key for c in changes]
    assert "initial-flag" in flag_keys
    assert "fdv1-replacement-flag" in flag_keys


def test_fdv2_no_fallback_without_header():
    """
    Test that FDv2 does NOT fall back to FDv1 when an error occurs
    but the fallback header is not present.
    """
    # Create mock primary that fails but doesn't signal fallback
    mock_primary: Synchronizer = Mock()
    mock_primary.name = "mock-primary"
    mock_primary.stop = Mock()

    mock_primary.sync.return_value = iter([
        Update(
            state=DataSourceState.INTERRUPTED,
            fallback_to_fdv1=False  # No fallback
        )
    ])

    # Create mock secondary
    mock_secondary: Synchronizer = Mock()
    mock_secondary.name = "mock-secondary"
    mock_secondary.stop = Mock()
    mock_secondary.sync.return_value = iter([
        Update(
            state=DataSourceState.VALID,
            fallback_to_fdv1=False
        )
    ])

    # Create FDv1 fallback (should not be used)
    td_fdv1 = TestDataV2.data_source()
    td_fdv1.update(td_fdv1.flag("fdv1-should-not-appear").on(True))

    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[MockDataSourceBuilder(mock_primary), MockDataSourceBuilder(mock_secondary)],
        fdv1_fallback_synchronizer=td_fdv1.builder,
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # Verify secondary was called (fallback to secondary, not FDv1)
    # Give it a moment to process
    import time
    time.sleep(0.2)

    # The primary should have been called, then secondary
    mock_primary.sync.assert_called()
    mock_secondary.sync.assert_called()


def test_fdv2_stays_on_fdv1_after_fallback():
    """
    Test that once FDv2 falls back to FDv1, it stays on FDv1 and doesn't
    attempt to recover to FDv2.
    """
    # Create mock primary that signals fallback
    mock_primary: Synchronizer = Mock()
    mock_primary.name = "mock-primary"
    mock_primary.stop = Mock()

    mock_primary.sync.return_value = iter([
        Update(
            state=DataSourceState.OFF,
            fallback_to_fdv1=True
        )
    ])

    # Create FDv1 fallback
    td_fdv1 = TestDataV2.data_source()
    td_fdv1.update(td_fdv1.flag("fdv1-flag").on(True))

    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[MockDataSourceBuilder(mock_primary)],
        fdv1_fallback_synchronizer=td_fdv1.builder,
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # Give it time to settle
    import time
    time.sleep(0.5)

    # Primary should only be called once (not retried after fallback)
    assert mock_primary.sync.call_count == 1

    # Verify FDv1 is serving data
    store = fdv2.store
    flag = store.get(FEATURES, "fdv1-flag", lambda x: x)
    assert flag is not None


def test_fdv2_initializer_should_run_until_success():
    """
    Test that FDv2 initializers will run in order until a successful run. Then
    the datasystem is expected to transition to run synchronizers.
    """
    initial_flag_data = '''
{
  "flags": {
    "feature-flag": {
      "key": "feature-flag",
      "version": 0,
      "on": false,
      "fallthrough": {
        "variation": 0
      },
      "variations": ["off", "on"]
    }
  }
}
'''
    f, path = tempfile.mkstemp(suffix='.json')
    try:
        os.write(f, initial_flag_data.encode("utf-8"))
        os.close(f)

        td_initializer = TestDataV2.data_source()
        td_initializer.update(td_initializer.flag("feature-flag").on(True))

        # We actually do not care what this synchronizer does.
        td_synchronizer = TestDataV2.data_source()

        data_system_config = DataSystemConfig(
            initializers=[file_ds_builder([path]), td_initializer.builder],
            synchronizers=[td_synchronizer.builder],
        )

        set_on_ready = Event()
        synchronizer_ran = Event()
        fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
        count = 0

        def listener(_: FlagChange):
            nonlocal count
            count += 1
            if count == 3:
                synchronizer_ran.set()

        fdv2.flag_change_listeners.add(listener)

        fdv2.start(set_on_ready)
        assert set_on_ready.wait(1), "Data system did not become ready in time"
        assert synchronizer_ran.wait(1), "Data system did not transition to synchronizer"
    finally:
        os.remove(path)


def test_fdv2_should_finish_initialization_on_first_successful_initializer():
    """
    Test that when a FDv2 initializer returns a basis and selector that the rest
    of the intializers will be skipped and the client starts synchronizing phase.
    """
    initial_flag_data = '''
{
  "flags": {
    "feature-flag": {
      "key": "feature-flag",
      "version": 0,
      "on": false,
      "fallthrough": {
        "variation": 0
      },
      "variations": ["off", "on"]
    }
  }
}
'''
    f, path = tempfile.mkstemp(suffix='.json')
    try:
        os.write(f, initial_flag_data.encode("utf-8"))
        os.close(f)

        td_initializer = TestDataV2.data_source()
        td_initializer.update(td_initializer.flag("feature-flag").on(True))

        # We actually do not care what this synchronizer does.
        td_synchronizer = TestDataV2.data_source()

        data_system_config = DataSystemConfig(
            initializers=[td_initializer.builder, file_ds_builder([path])],
            synchronizers=None,
        )

        set_on_ready = Event()
        fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
        count = 0

        def listener(_: FlagChange):
            nonlocal count
            count += 1

        fdv2.flag_change_listeners.add(listener)

        fdv2.start(set_on_ready)
        assert set_on_ready.wait(1), "Data system did not become ready in time"
        assert count == 1, "Invalid initializer process"
        fdv2.stop()
    finally:
        os.remove(path)


def _basis_with_one_flag(flag_key: str, fallback_to_fdv1: bool) -> Basis:
    """Builds a Basis containing a single flag, optionally carrying the FDv1 fallback signal."""
    builder = ChangeSetBuilder()
    builder.start(IntentCode.TRANSFER_FULL)
    builder.add_put(
        ObjectKind.FLAG,
        flag_key,
        1,
        {"key": flag_key, "version": 1, "on": True, "variations": [True, False]},
    )
    change_set = builder.finish(Selector(state="initializer-state", version=1))
    return Basis(
        change_set=change_set,
        persist=True,
        environment_id=None,
        fallback_to_fdv1=fallback_to_fdv1,
    )


def test_fdv2_initializer_fallback_with_payload_engages_fdv1_synchronizer():
    """
    When an initializer returns a successful Basis carrying the FDv1 fallback
    signal, the SDK must apply the payload, skip configured FDv2 synchronizers,
    and run the FDv1 Fallback Synchronizer instead.
    """
    init = _StaticInitializer(
        "fallback-initializer",
        _Success(value=_basis_with_one_flag("init-flag", fallback_to_fdv1=True)),
    )

    # FDv2 streaming synchronizer that should never produce updates because we
    # were directed to fall back during initialization.
    fdv2_sync_mock: Synchronizer = Mock()
    fdv2_sync_mock.name = "fdv2-sync-should-not-run"
    fdv2_sync_mock.stop = Mock()
    fdv2_sync_mock.sync.return_value = iter([])

    td_fdv1 = TestDataV2.data_source()
    td_fdv1.update(td_fdv1.flag("fdv1-flag").on(True))

    data_system_config = DataSystemConfig(
        initializers=[_InitializerBuilder(init)],
        synchronizers=[MockDataSourceBuilder(fdv2_sync_mock)],
        fdv1_fallback_synchronizer=td_fdv1.builder,
    )

    fdv1_flag_seen = Event()
    init_flag_seen = Event()

    def listener(flag_change: FlagChange):
        if flag_change.key == "init-flag":
            init_flag_seen.set()
        elif flag_change.key == "fdv1-flag":
            fdv1_flag_seen.set()

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.flag_change_listeners.add(listener)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"
    # The initializer's payload must be applied before the handoff.
    assert init_flag_seen.wait(1), "Initializer payload was not applied before fallback"
    # The configured FDv2 synchronizer must not run after a directive.
    fdv2_sync_mock.sync.assert_not_called()
    # And the FDv1 Fallback Synchronizer must take over.
    assert fdv1_flag_seen.wait(1), "FDv1 fallback synchronizer did not run after directive"


def test_fdv2_initializer_fallback_waits_out_the_fallback_ttl(short_fallback_ttl):
    init = _StaticInitializer(
        "fallback-initializer-no-fdv1",
        _Fail(
            error="boom",
            exception=None,
            headers={_LD_FD_FALLBACK_HEADER: 'true'},
        ),
    )
    builder = _ScriptedBuilder([
        [Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("fdv2-flag", False).change_set)],
    ])
    data_system_config = DataSystemConfig(
        initializers=[_InitializerBuilder(init)],
        synchronizers=[builder],
        fdv1_fallback_synchronizer=None,
    )
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    states: List[DataSourceState] = []
    fdv2.data_source_status_provider.add_listener(lambda status: states.append(status.state))
    flag_seen = Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system with an initializer that requests a fallback to FDv1, which is not configured.
    started = time.monotonic()
    fdv2.start(Event())

    # The FDv2 synchronizer runs only once the Fallback TTL has elapsed.
    assert flag_seen.wait(2), "The synchronizer did not run after the Fallback TTL"
    assert time.monotonic() - started >= 0.2

    # The data system never reported OFF.
    assert DataSourceState.OFF not in states
    fdv2.stop()


def test_fdv2_initializer_fallback_uses_the_server_fallback_ttl():
    # The initializer requests a fallback to FDv1 for 1 second.
    init = _StaticInitializer(
        "fallback-initializer",
        _Fail(
            error="boom",
            exception=None,
            headers={_LD_FD_FALLBACK_HEADER: 'true', _LD_FD_FALLBACK_TTL_HEADER: '1'},
        ),
    )
    builder = _ScriptedBuilder([
        [Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("fdv2-flag", False).change_set)],
    ])
    data_system_config = DataSystemConfig(initializers=[_InitializerBuilder(init)], synchronizers=[builder])
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    flag_seen = Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system with an initializer that requests a fallback to FDv1, which is not configured.
    started = time.monotonic()
    fdv2.start(Event())

    # The FDv2 synchronizer runs once the server's Fallback TTL has elapsed.
    assert flag_seen.wait(3), "The synchronizer did not run after the server's Fallback TTL"
    # The flag arrived after the 1-second TTL.
    assert time.monotonic() - started >= 1
    fdv2.stop()


def test_fdv2_restarts_after_the_server_fallback_ttl():
    builder = _ScriptedBuilder([
        # The first run requests a fallback to FDv1 for 200 ms.
        [Update(state=DataSourceState.INTERRUPTED, fallback_to_fdv1=True, fallback_ttl=0.2)],
        # The run after the Fallback TTL delivers a flag.
        [Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("fdv2-flag", False).change_set)],
    ])
    fdv2 = FDv2(Config(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[builder]))

    states: List[DataSourceState] = []
    fdv2.data_source_status_provider.add_listener(lambda status: states.append(status.state))
    flag_seen = Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system with a synchronizer that requests a fallback to FDv1, which is not configured.
    started = time.monotonic()
    fdv2.start(Event())

    # The synchronizer runs again only once the server's Fallback TTL has elapsed.
    assert flag_seen.wait(2), "The synchronizer did not run again after the Fallback TTL"
    assert builder.build_count == 2
    assert time.monotonic() - started >= 0.2

    # The data system never reported OFF.
    assert DataSourceState.OFF not in states
    fdv2.stop()


def test_fdv2_keeps_fdv1_running_on_a_repeated_directive():
    # The primary requests a fallback to FDv1.
    primary = _ScriptedBuilder([[Update(state=DataSourceState.INTERRUPTED, fallback_to_fdv1=True)]])
    fdv1 = _ScriptedBuilder([[
        # The FDv1 fallback reports another directive, then delivers a flag.
        Update(state=DataSourceState.VALID, fallback_to_fdv1=True),
        Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("fdv1-flag", False).change_set),
    ]])
    data_system_config = DataSystemConfig(initializers=None, synchronizers=[primary], fdv1_fallback_synchronizer=fdv1)
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    flag_seen = Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the FDv1 fallback to deliver its flag after the second directive.
    fdv2.start(Event())
    assert flag_seen.wait(2), "The FDv1 fallback did not deliver its flag"

    # The FDv1 fallback kept running instead of being restarted.
    assert fdv1.build_count == 1
    fdv2.stop()


def test_fdv2_keeps_fdv1_polling_after_a_directive_on_an_error():
    # The primary requests a fallback to FDv1.
    primary = _ScriptedBuilder([[Update(state=DataSourceState.INTERRUPTED, fallback_to_fdv1=True)]])
    requester = ListBasedRequester(results=chain(
        # The first FDv1 poll fails with a 503 that carries another directive.
        [_Fail(error="error", exception=UnsuccessfulResponseException(503), headers={_LD_FD_FALLBACK_HEADER: 'true'})],
        # Every later poll delivers a flag.
        repeat(_Success(value=PollingResponse(_basis_with_one_flag("fdv1-flag", False).change_set, {}))),
    ))
    fdv1 = MockDataSourceBuilder(PollingDataSource(poll_interval=0.01, requester=requester))
    data_system_config = DataSystemConfig(initializers=None, synchronizers=[primary], fdv1_fallback_synchronizer=fdv1)
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    flag_seen = Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the FDv1 fallback to deliver its flag.
    fdv2.start(Event())

    # The FDv1 fallback kept polling after the directive instead of being parked.
    assert flag_seen.wait(2), "The FDv1 fallback did not poll again after the directive"
    fdv2.stop()


def test_fdv2_returns_from_fdv1_when_the_fallback_ttl_ends(monkeypatch):
    monkeypatch.setattr("ldclient.impl.datasystem.fdv2._CONDITION_CHECK_INTERVAL", 0.05)
    primary = _ScriptedBuilder([
        # The first run requests a fallback to FDv1 for 200 ms.
        [Update(state=DataSourceState.INTERRUPTED, fallback_to_fdv1=True, fallback_ttl=0.2)],
        # The run after the fallback ends delivers a flag.
        [Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("fdv2-flag", False).change_set)],
    ])
    # The FDv1 fallback keeps running until it is stopped.
    fdv1 = _ScriptedBuilder([[Update(state=DataSourceState.VALID)]])
    data_system_config = DataSystemConfig(initializers=None, synchronizers=[primary], fdv1_fallback_synchronizer=fdv1)
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    flag_seen = Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the primary to run again after the Fallback TTL ends.
    fdv2.start(Event())
    assert flag_seen.wait(2), "The primary did not run again after the Fallback TTL ended"

    # The FDv1 fallback ran once, and the primary ran again after it.
    assert fdv1.build_count == 1
    assert primary.build_count == 2
    fdv2.stop()


def test_fdv2_falls_back_to_the_next_synchronizer(monkeypatch):
    monkeypatch.setattr("ldclient.impl.datasystem.fdv2._CONDITION_CHECK_INTERVAL", 0.05)
    # Each read of the clock is 11 seconds later, past the 10 seconds a synchronizer has to initialize.
    monkeypatch.setattr(fdv2_common, "monotonic_seconds", _SteppingClock(11))
    # The primary reports a normal failure and keeps running.
    primary = _ScriptedBuilder([[Update(state=DataSourceState.INTERRUPTED)]])
    # The fallback delivers a flag.
    fallback = _ScriptedBuilder([
        [Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("fallback-flag", False).change_set)],
    ])
    fdv2 = FDv2(Config(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[primary, fallback]))
    flag_seen = Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the fallback condition to move it to the fallback.
    fdv2.start(Event())
    assert flag_seen.wait(2), "The data system did not move to the fallback"

    # Each synchronizer ran once.
    assert primary.build_count == 1
    assert fallback.build_count == 1
    fdv2.stop()


def test_fdv2_recovers_to_the_primary(monkeypatch):
    monkeypatch.setattr("ldclient.impl.datasystem.fdv2._CONDITION_CHECK_INTERVAL", 0.05)
    # Each read of the clock is 301 seconds later, past the 5 minutes of health that recovery needs.
    monkeypatch.setattr(fdv2_common, "monotonic_seconds", _SteppingClock(301))
    primary = _ScriptedBuilder([
        # The first run reports a normal failure and keeps running.
        [Update(state=DataSourceState.INTERRUPTED)],
        # The run after recovery delivers a flag.
        [Update(state=DataSourceState.VALID, change_set=_basis_with_one_flag("primary-flag", False).change_set)],
    ])
    # The fallback is healthy.
    fallback = _ScriptedBuilder([[Update(state=DataSourceState.VALID)]])
    fdv2 = FDv2(Config(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[primary, fallback]))
    flag_seen = Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the recovery condition to return it to the primary.
    fdv2.start(Event())
    assert flag_seen.wait(2), "The data system did not return to the primary"

    # The fallback ran once, and the primary ran again after it.
    assert primary.build_count == 2
    assert fallback.build_count == 1
    fdv2.stop()


def test_fdv2_synchronizer_fallback_on_success_with_payload():
    """
    When a synchronizer emits a Valid update carrying both a ChangeSet and the
    FDv1 fallback signal, the SDK must apply the payload before handing off
    to the FDv1 Fallback Synchronizer.
    """
    builder = ChangeSetBuilder()
    builder.start(IntentCode.TRANSFER_FULL)
    builder.add_put(
        ObjectKind.FLAG,
        "fdv2-payload-flag",
        1,
        {"key": "fdv2-payload-flag", "version": 1, "on": True, "variations": [True, False]},
    )
    change_set = builder.finish(Selector(state="state", version=1))

    mock_primary: Synchronizer = Mock()
    mock_primary.name = "mock-primary"
    mock_primary.stop = Mock()
    mock_primary.sync.return_value = iter([
        Update(
            state=DataSourceState.VALID,
            change_set=change_set,
            fallback_to_fdv1=True,
        )
    ])

    td_fdv1 = TestDataV2.data_source()
    td_fdv1.update(td_fdv1.flag("fdv1-flag").on(True))

    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[MockDataSourceBuilder(mock_primary)],
        fdv1_fallback_synchronizer=td_fdv1.builder,
    )

    fdv1_flag_seen = Event()
    payload_flag_seen = Event()

    def listener(flag_change: FlagChange):
        if flag_change.key == "fdv2-payload-flag":
            payload_flag_seen.set()
        elif flag_change.key == "fdv1-flag":
            fdv1_flag_seen.set()

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.flag_change_listeners.add(listener)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"
    # The Valid update's payload must be applied before the handoff.
    assert payload_flag_seen.wait(1), "FDv2 payload was not applied before fallback"
    assert fdv1_flag_seen.wait(1), "FDv1 fallback synchronizer did not run after directive"


def test_environment_id_from_initializer_basis():
    builder = ChangeSetBuilder()
    builder.start(IntentCode.TRANSFER_FULL)
    change_set = builder.finish(Selector(state="initializer-state", version=1))
    init = _StaticInitializer(
        "envid-initializer",
        _Success(value=Basis(change_set=change_set, persist=True, environment_id="env-from-initializer")),
    )

    fdv2 = FDv2(
        Config(sdk_key="dummy"),
        DataSystemConfig(initializers=[_InitializerBuilder(init)], synchronizers=None),
    )

    assert fdv2.environment_id is None

    set_on_ready = Event()
    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    assert fdv2.environment_id == "env-from-initializer"
    fdv2.stop()


def test_environment_id_is_not_recorded_from_initializer_error_headers():
    init = _StaticInitializer(
        "failing-initializer",
        _Fail(error="boom", exception=None, headers={_LD_ENVID_HEADER: 'env-from-error'}),
    )

    fdv2 = FDv2(
        Config(sdk_key="dummy"),
        DataSystemConfig(initializers=[_InitializerBuilder(init)], synchronizers=None),
    )

    set_on_ready = Event()
    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    assert fdv2.environment_id is None
    fdv2.stop()


def test_environment_id_from_synchronizer_update():
    sync_mock: Synchronizer = Mock()
    sync_mock.name = "envid-sync"
    sync_mock.stop = Mock()
    sync_mock.sync.return_value = iter([
        Update(state=DataSourceState.VALID, environment_id="env-from-sync"),
    ])

    fdv2 = FDv2(
        Config(sdk_key="dummy"),
        DataSystemConfig(initializers=None, synchronizers=[MockDataSourceBuilder(sync_mock)]),
    )

    set_on_ready = Event()
    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    assert fdv2.environment_id == "env-from-sync"
    fdv2.stop()


def test_environment_id_is_not_recorded_from_non_valid_updates():
    sync_mock: Synchronizer = Mock()
    sync_mock.name = "envid-sync"
    sync_mock.stop = Mock()
    sync_mock.sync.return_value = iter([
        Update(state=DataSourceState.VALID, environment_id="env-from-sync"),
        Update(state=DataSourceState.INTERRUPTED, environment_id="env-from-interrupted"),
    ])

    fdv2 = FDv2(
        Config(sdk_key="dummy"),
        DataSystemConfig(initializers=None, synchronizers=[MockDataSourceBuilder(sync_mock)]),
    )

    set_on_ready = Event()
    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    assert fdv2.environment_id == "env-from-sync"
    fdv2.stop()


def test_warns_when_payload_filter_key_is_configured(caplog):
    caplog.set_level(logging.WARNING, logger="ldclient.util")
    FDv2(Config(sdk_key="dummy", payload_filter_key="microservice-1"), DataSystemConfig(initializers=None, synchronizers=None))

    assert any("Payload filtering is not supported with the FDv2 data system" in record.message for record in caplog.records)


def test_does_not_warn_when_payload_filter_key_is_not_configured(caplog):
    caplog.set_level(logging.WARNING, logger="ldclient.util")
    FDv2(Config(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=None))

    assert not any("Payload filtering" in record.message for record in caplog.records)


class _BlockingInitializer(Initializer):
    """An initializer whose fetch waits until stop is called, then returns data."""

    def __init__(self):
        self.fetching = Event()
        self.stopped = Event()

    @property
    def name(self) -> str:
        return "blocking"

    def fetch(self, ss: SelectorStore) -> BasisResult:
        self.fetching.set()
        self.stopped.wait(5)
        builder = ChangeSetBuilder()
        builder.start(IntentCode.TRANSFER_FULL)
        change_set = builder.finish(Selector(state="blocking-state", version=1))
        return _Success(value=Basis(change_set=change_set, persist=False, environment_id=None))

    def stop(self):
        self.stopped.set()


def test_stop_stops_the_initializer_in_progress_and_ignores_its_result():
    initializer = _BlockingInitializer()
    td = TestDataV2.data_source()
    fdv2 = FDv2(
        Config(sdk_key="dummy"),
        DataSystemConfig(initializers=[_InitializerBuilder(initializer)], synchronizers=[td.builder]),
    )
    set_on_ready = Event()
    fdv2.start(set_on_ready)
    assert initializer.fetching.wait(5), "The initializer did not start"

    fdv2.stop()

    assert initializer.stopped.is_set()
    # The initializer returned data after stop. The data system does not apply it.
    assert not set_on_ready.is_set()
    assert not fdv2.store.initialized


class _InitializerWithoutStop:
    """An initializer that matches the protocol but does not inherit from it, so it has no stop."""

    def __init__(self):
        self.fetching = Event()
        self.release = Event()

    @property
    def name(self) -> str:
        return "without-stop"

    def fetch(self, ss: SelectorStore) -> BasisResult:
        self.fetching.set()
        self.release.wait(5)
        return _Fail(error="released")


def test_stop_accepts_an_initializer_in_progress_without_a_stop_method(caplog):
    initializer = _InitializerWithoutStop()
    fdv2 = FDv2(
        Config(sdk_key="dummy"),
        DataSystemConfig(initializers=[_InitializerBuilder(initializer)], synchronizers=None),
    )
    fdv2.start(Event())
    assert initializer.fetching.wait(5), "The initializer did not start"

    # The initializer cannot be stopped, so release it shortly after stop begins.
    release = Timer(0.2, initializer.release.set)
    release.start()
    fdv2.stop()
    release.join()

    assert not any(record.levelno >= logging.ERROR for record in caplog.records)


class _StopBeforeNextBuildLock(ReadWriteLock):
    """
    Once armed, the next time the synchronizer loop takes this lock, the lock runs stop on another
    thread and holds the loop back until stop has released the lock. That places stop between the
    loop's check of the stop event and the lock under which it builds the next synchronizer.
    """

    def __init__(self):
        super().__init__()
        self.fdv2 = None
        self.armed = Event()
        self.stop_released = Event()
        self.stop_thread = None

    @contextmanager
    def write(self):
        if current_thread().name == "FDv2-synchronizers" and self.armed.is_set() and self.stop_thread is None:
            self.stop_thread = Thread(target=self.fdv2.stop, name="test-stop", daemon=True)
            self.stop_thread.start()
            assert self.stop_released.wait(5), "Stop did not release the lock"
        try:
            with super().write():
                yield self
        finally:
            if current_thread() is self.stop_thread:
                self.stop_released.set()


class _FailingSynchronizer(_ScriptedSynchronizer):
    """Reports a failure, then calls on_stop when the data system stops it."""

    def __init__(self, on_stop):
        super().__init__([Update(state=DataSourceState.VALID), Update(state=DataSourceState.OFF)])
        self._on_stop = on_stop

    def stop(self):
        self._on_stop()
        super().stop()


def test_stop_between_loop_check_and_build_does_not_leak_a_synchronizer(short_park_delays):
    lock = _StopBeforeNextBuildLock()
    # The primary fails, so the loop moves on to build the secondary.
    primary = _FailingSynchronizer(on_stop=lock.armed.set)
    secondary = _ScriptedBuilder([[]])
    fdv2 = FDv2(
        Config(sdk_key="dummy"),
        DataSystemConfig(initializers=None, synchronizers=[MockDataSourceBuilder(primary), secondary]),
    )
    fdv2._lock = lock
    lock.fdv2 = fdv2

    fdv2.start(Event())
    assert lock.armed.wait(5), "The primary synchronizer did not fail"
    assert lock.stop_released.wait(5), "Stop did not run before the secondary was built"

    lock.stop_thread.join(2)
    assert not lock.stop_thread.is_alive(), "Stop waited for a synchronizer thread that did not exit"
    assert secondary.build_count == 0
    for thread in fdv2._threads:
        assert not thread.is_alive(), "Thread %s did not exit" % thread.name


class _UnstoppableSynchronizer(Synchronizer):
    """A synchronizer whose stop does not end its sync, which waits until the test releases it."""

    def __init__(self):
        self.release = Event()

    @property
    def name(self) -> str:
        return "unstoppable"

    def sync(self, _: SelectorStore):
        yield Update(state=DataSourceState.VALID)
        self.release.wait(5)

    def stop(self):
        pass


def test_stop_wakes_a_synchronizer_loop_that_stop_does_not_end():
    synchronizer = _UnstoppableSynchronizer()
    fdv2 = FDv2(
        Config(sdk_key="dummy"),
        DataSystemConfig(initializers=None, synchronizers=[MockDataSourceBuilder(synchronizer)]),
    )
    set_on_ready = Event()
    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    try:
        started = time.monotonic()
        fdv2.stop()
        assert time.monotonic() - started < 2, "Stop waited out the thread join timeout"
        for thread in fdv2._threads:
            assert not thread.is_alive(), "Thread %s did not exit" % thread.name
    finally:
        synchronizer.release.set()


@pytest.mark.parametrize(
    "result",
    [
        _Success(value=_basis_with_one_flag("init-flag", fallback_to_fdv1=True)),
        _Fail(error="boom", exception=None, headers={_LD_FD_FALLBACK_HEADER: 'true'}),
    ],
    ids=["payload", "error"],
)
def test_fdv2_initializer_fallback_without_synchronizers_does_not_engage_fdv1(result):
    # The FDv1 fallback stands in for the configured FDv2 synchronizers, so with none
    # configured the directive must not start it.
    fdv1 = _ScriptedBuilder([[Update(state=DataSourceState.VALID)]])
    data_system_config = DataSystemConfig(
        initializers=[_InitializerBuilder(_StaticInitializer("fallback-initializer", result))],
        synchronizers=None,
        fdv1_fallback_synchronizer=fdv1,
    )
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    set_on_ready = Event()
    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # The main loop ends without starting a synchronizer thread.
    main_thread = fdv2._threads[0]
    main_thread.join(1)
    assert not main_thread.is_alive()
    assert len(fdv2._threads) == 1
    assert fdv1.build_count == 0
    fdv2.stop()
