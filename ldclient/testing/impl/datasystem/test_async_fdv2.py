# pylint: disable=missing-docstring

import asyncio
import logging
import time
from typing import Any, AsyncGenerator, Dict, List, Mapping, Optional, Union

import pytest

from ldclient.async_config import AsyncConfig, AsyncDataSystemConfig
from ldclient.async_feature_store import AsyncInMemoryFeatureStore
from ldclient.config import (
    DataSourceBuilder,
    DataSourceBuilderConfig,
    DataSystemConfig
)
from ldclient.impl.datasystem import DataAvailability, fdv2_common
from ldclient.impl.datasystem.async_fdv2 import (
    AsyncFDv2,
    _AsyncFeatureStoreClientWrapper
)
from ldclient.impl.util import (
    _LD_ENVID_HEADER,
    _LD_FD_FALLBACK_HEADER,
    _LD_FD_FALLBACK_TTL_HEADER,
    _Fail,
    _Success
)
from ldclient.integrations.test_datav2 import TestDataV2
from ldclient.interfaces import (
    AsyncFeatureStore,
    Basis,
    BasisResult,
    ChangeSetBuilder,
    DataSourceState,
    DataSourceStatus,
    DataStoreStatus,
    FlagChange,
    IntentCode,
    ObjectKind,
    Selector,
    SelectorStore,
    Update
)
from ldclient.testing.test_util import no_retry_jitter
from ldclient.versioned_data_kind import FEATURES, SEGMENTS, VersionedDataKind


class MockAsyncSynchronizer:
    """A controllable async synchronizer for testing."""

    def __init__(self, updates: Optional[List[Update]] = None):
        self._updates = updates or []
        self._queue: asyncio.Queue = asyncio.Queue()
        self._stopped = False
        # Pre-populate the queue with provided updates
        for u in self._updates:
            self._queue.put_nowait(u)

    @property
    def name(self) -> str:
        return "MockAsyncSynchronizer"

    async def sync(self, ss: SelectorStore) -> AsyncGenerator[Update, None]:
        while not self._stopped:
            try:
                update = await asyncio.wait_for(self._queue.get(), timeout=0.1)
                yield update
            except asyncio.TimeoutError:
                continue

    async def stop(self) -> None:
        self._stopped = True

    async def push(self, update: Update):
        await self._queue.put(update)


class MockAsyncSynchronizerBuilder(DataSourceBuilder):
    def __init__(self, synchronizer: MockAsyncSynchronizer):
        self._sync = synchronizer

    def build(self, config: DataSourceBuilderConfig):
        return self._sync


class _ScriptedAsyncBuilder(DataSourceBuilder):
    """Builds a synchronizer from each list of updates or exception, repeating the last as many times as needed."""

    def __init__(self, scripts: List[Union[List[Update], Exception]]):
        self._scripts = scripts
        self.build_count = 0

    def build(self, _: DataSourceBuilderConfig) -> MockAsyncSynchronizer:
        script = self._scripts[min(self.build_count, len(self._scripts) - 1)]
        self.build_count += 1
        if isinstance(script, Exception):
            raise script
        return MockAsyncSynchronizer(script)


class _FailingStopAsyncSynchronizer(MockAsyncSynchronizer):
    """A mock synchronizer whose stop raises after it ends the sync."""

    async def stop(self) -> None:
        await super().stop()
        raise RuntimeError("stop failed")


class _SequenceAsyncBuilder(DataSourceBuilder):
    """Builds each synchronizer in turn, repeating the last as many times as needed."""

    def __init__(self, synchronizers: List[MockAsyncSynchronizer]):
        self._synchronizers = synchronizers
        self.build_count = 0

    def build(self, _: DataSourceBuilderConfig) -> MockAsyncSynchronizer:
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


class MockAsyncInitializer:
    """A controllable async initializer for testing."""

    def __init__(self, result: BasisResult):
        self._result = result

    @property
    def name(self) -> str:
        return "MockAsyncInitializer"

    async def fetch(self, ss: SelectorStore) -> BasisResult:
        return self._result


class MockAsyncInitializerBuilder(DataSourceBuilder):
    def __init__(self, initializer: MockAsyncInitializer):
        self._init = initializer

    def build(self, config: DataSourceBuilderConfig):
        return self._init


@pytest.mark.asyncio
@pytest.mark.parametrize("with_flag", [False, True])
async def test_selectorless_initializer_signals_ready_after_exhaustion(with_flag):
    ready = asyncio.Event()
    failed_poll_called = asyncio.Event()
    builder = ChangeSetBuilder()
    builder.start(IntentCode.TRANSFER_FULL)
    if with_flag:
        builder.add_put(ObjectKind.FLAG, "flag", 1, {"key": "flag", "version": 1})
    basis = Basis(builder.finish(Selector.no_selector()), False, None)
    poll = MockAsyncInitializer(_Success(value=basis))

    class FailingPoll(MockAsyncInitializer):
        async def fetch(self, ss):
            assert not ready.is_set()
            failed_poll_called.set()
            return await super().fetch(ss)

    failed_poll = FailingPoll(_Fail(error="poll failed", exception=None))
    synchronizer = MockAsyncSynchronizer()
    data_system = AsyncFDv2(AsyncConfig(sdk_key="dummy"), DataSystemConfig(
        initializers=[MockAsyncInitializerBuilder(poll), MockAsyncInitializerBuilder(failed_poll)],
        synchronizers=[MockAsyncSynchronizerBuilder(synchronizer)],
    ))
    data_system.start(ready)
    try:
        await asyncio.wait_for(ready.wait(), timeout=1)
        assert failed_poll_called.is_set()
        assert await data_system._store.is_ready()
    finally:
        await data_system.stop()


@pytest.mark.asyncio
async def test_initializer_exhaustion_does_not_signal_ready_from_persistent_data():
    persistent_store = AsyncInMemoryFeatureStore()
    await persistent_store.init({FEATURES: {}})
    failed_poll = MockAsyncInitializer(_Fail(error="poll failed", exception=None))
    data_system = AsyncFDv2(AsyncConfig(sdk_key="dummy"), AsyncDataSystemConfig(
        initializers=[MockAsyncInitializerBuilder(failed_poll)],
        data_store=persistent_store,
    ))
    ready = asyncio.Event()
    try:
        await data_system._run_initializers(ready)
        assert await data_system._store.is_ready()
        assert not data_system._store.is_memory_initialized()
        assert not ready.is_set()
    finally:
        await data_system.stop()


def _make_valid_basis() -> Basis:
    builder = ChangeSetBuilder()
    builder.start(IntentCode.TRANSFER_FULL)
    builder.add_put(ObjectKind.FLAG, "my-flag", 1, {"key": "my-flag", "version": 1})
    selector = Selector(state="p:test:1", version=1)
    change_set = builder.finish(selector)
    return Basis(change_set=change_set, persist=False, environment_id=None)


def _make_valid_update() -> Update:
    builder = ChangeSetBuilder()
    builder.start(IntentCode.TRANSFER_FULL)
    builder.add_put(ObjectKind.FLAG, "my-flag", 1, {"key": "my-flag", "version": 1})
    selector = Selector(state="p:test:1", version=1)
    change_set = builder.finish(selector)
    return Update(state=DataSourceState.VALID, change_set=change_set)


@pytest.mark.asyncio
async def test_environment_id_from_initializer_basis():
    builder = ChangeSetBuilder()
    builder.start(IntentCode.TRANSFER_FULL)
    change_set = builder.finish(Selector(state="initializer-state", version=1))
    initializer = MockAsyncInitializer(
        _Success(value=Basis(change_set=change_set, persist=True, environment_id="env-from-initializer")),
    )
    data_system = AsyncFDv2(AsyncConfig(sdk_key="dummy"), AsyncDataSystemConfig(
        initializers=[MockAsyncInitializerBuilder(initializer)],
    ))
    assert data_system.environment_id is None

    ready = asyncio.Event()
    data_system.start(ready)
    try:
        await asyncio.wait_for(ready.wait(), timeout=1)
        assert data_system.environment_id == "env-from-initializer"
    finally:
        await data_system.stop()


@pytest.mark.asyncio
async def test_environment_id_is_not_recorded_from_initializer_error_headers():
    initializer = MockAsyncInitializer(
        _Fail(error="boom", exception=None, headers={_LD_ENVID_HEADER: 'env-from-error'}),
    )
    data_system = AsyncFDv2(AsyncConfig(sdk_key="dummy"), AsyncDataSystemConfig(
        initializers=[MockAsyncInitializerBuilder(initializer)],
    ))

    ready = asyncio.Event()
    data_system.start(ready)
    try:
        await asyncio.wait_for(ready.wait(), timeout=1)
        assert data_system.environment_id is None
    finally:
        await data_system.stop()


@pytest.mark.asyncio
async def test_environment_id_is_recorded_only_from_valid_updates():
    synchronizer = MockAsyncSynchronizer([
        Update(state=DataSourceState.VALID, environment_id="env-from-sync"),
        # A later VALID update without an environment ID keeps the known one.
        Update(state=DataSourceState.VALID, environment_id=None),
        Update(state=DataSourceState.VALID, environment_id=""),
        Update(state=DataSourceState.INTERRUPTED, environment_id="env-from-interrupted"),
    ])
    data_system = AsyncFDv2(AsyncConfig(sdk_key="dummy"), AsyncDataSystemConfig(
        synchronizers=[MockAsyncSynchronizerBuilder(synchronizer)],
    ))
    interrupted = asyncio.Event()

    def on_status(status: DataSourceStatus):
        if status.state == DataSourceState.INTERRUPTED:
            interrupted.set()

    data_system.data_source_status_provider.add_listener(on_status)

    data_system.start(asyncio.Event())
    try:
        await asyncio.wait_for(interrupted.wait(), timeout=1)
        assert data_system.environment_id == "env-from-sync"
    finally:
        await data_system.stop()


@pytest.mark.asyncio
async def test_async_fdv2_basic_start_stop():
    td = TestDataV2.data_source()
    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[td.async_builder],
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)
    assert ready_event.is_set()

    await fdv2.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("synchronizer_count", [1, 2])
async def test_async_fdv2_stop_reports_off_without_a_synchronizer_failure_warning(caplog, synchronizer_count):
    td = TestDataV2.data_source()
    fdv2 = AsyncFDv2(
        AsyncConfig(sdk_key="dummy"),
        DataSystemConfig(initializers=None, synchronizers=[td.async_builder] * synchronizer_count),
    )
    ready_event = asyncio.Event()
    fdv2.start(ready_event)
    await asyncio.wait_for(ready_event.wait(), timeout=2)

    await fdv2.stop()

    assert fdv2.data_source_status_provider.status.state == DataSourceState.OFF
    # Stop ends the synchronizer. That is not a failure, so it is not reported.
    assert not any(record.levelno >= logging.WARNING for record in caplog.records)


@pytest.mark.asyncio
async def test_async_fdv2_synchronizer_receives_updates():
    td = TestDataV2.data_source()
    td.update(td.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[td.async_builder],
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)

    # Data should be available
    assert (await fdv2.data_availability()).at_least(DataAvailability.REFRESHED)

    # Check we can read the flag
    store = fdv2.store
    flag = await store.get(FEATURES, "feature-flag")
    assert flag is not None
    assert flag["key"] == "feature-flag"

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_flag_change_listener():
    td = TestDataV2.data_source()
    td.update(td.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[td.async_builder],
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)

    changes: List[FlagChange] = []
    flag_changed = asyncio.Event()

    def listener(change: FlagChange):
        changes.append(change)
        if len(changes) >= 2:
            flag_changed.set()

    fdv2.flag_change_listeners.add(listener)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)

    # Trigger another update
    td.update(td.flag("feature-flag").on(False))

    await asyncio.wait_for(flag_changed.wait(), timeout=2)
    assert len(changes) >= 2
    assert all(c.key == "feature-flag" for c in changes)

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_two_phase_init():
    td_initializer = TestDataV2.data_source()
    td_initializer.update(td_initializer.flag("feature-flag").on(True))

    td_synchronizer = TestDataV2.data_source()
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(False))

    data_system_config = DataSystemConfig(
        initializers=[td_initializer.async_builder],
        synchronizers=[td_synchronizer.async_builder],
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)
    assert (await fdv2.data_availability()).at_least(DataAvailability.REFRESHED)

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_initializer_async():
    """Test with a pure async initializer."""
    basis = _make_valid_basis()
    init = MockAsyncInitializer(_Success(basis))
    init_builder = MockAsyncInitializerBuilder(init)

    # Empty synchronizer that just keeps running
    sync_mock = MockAsyncSynchronizer()
    sync_builder = MockAsyncSynchronizerBuilder(sync_mock)

    data_system_config = DataSystemConfig(
        initializers=[init_builder],
        synchronizers=[sync_builder],
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)
    assert (await fdv2.data_availability()).at_least(DataAvailability.REFRESHED)

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_fallsback_to_secondary_synchronizer():
    """When primary synchronizer yields nothing, should move to secondary."""
    td = TestDataV2.data_source()
    td.update(td.flag("feature-flag").on(True))

    # An async synchronizer that immediately stops (produces no updates)
    empty_sync = MockAsyncSynchronizer()
    empty_sync._stopped = True  # pre-stopped — yields nothing
    empty_builder = MockAsyncSynchronizerBuilder(empty_sync)

    data_system_config = DataSystemConfig(
        initializers=[td.async_builder],
        synchronizers=[empty_builder, td.async_builder],
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)
    assert (await fdv2.data_availability()).at_least(DataAvailability.REFRESHED)

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_falls_back_to_fdv1_on_synchronizer_signal():
    """Synchronizer yielding fallback_to_fdv1=True triggers FDv1 fallback."""
    td_fdv1 = TestDataV2.data_source()
    td_fdv1.update(td_fdv1.flag("fdv1-flag").on(True))

    # Primary synchronizer signals FDv1 fallback
    fallback_update = Update(state=DataSourceState.OFF, fallback_to_fdv1=True)
    primary_sync = MockAsyncSynchronizer([fallback_update])
    primary_builder = MockAsyncSynchronizerBuilder(primary_sync)

    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[primary_builder],
        fdv1_fallback_synchronizer=td_fdv1.async_builder,
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)
    assert (await fdv2.data_availability()).at_least(DataAvailability.REFRESHED)

    store = fdv2.store
    flag = await store.get(FEATURES, "fdv1-flag")
    assert flag is not None

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_data_availability_defaults_when_no_sources():
    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=None,
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)
    # No sources means target is CACHED, and data is also CACHED (or DEFAULTS)
    assert fdv2.target_availability == DataAvailability.CACHED

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_data_availability_refreshed_with_data():
    td = TestDataV2.data_source()
    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[td.async_builder],
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)
    assert (await fdv2.data_availability()).at_least(DataAvailability.REFRESHED)
    assert fdv2.target_availability.at_least(DataAvailability.REFRESHED)

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_disabled_immediately_signals_ready():
    td = TestDataV2.data_source()
    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[td.async_builder],
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy", offline=True), data_system_config)
    fdv2.start(ready_event)

    # Should be ready immediately because disabled
    await asyncio.wait_for(ready_event.wait(), timeout=1)
    assert ready_event.is_set()

    await fdv2.stop()


class ListAsyncSynchronizer:
    """An async synchronizer that yields a fixed list of updates and then
    completes. A completed iterator signals an unexpected failure to the
    coordinator, so the coordinator parks it and moves on to the next synchronizer."""

    def __init__(self, name: str, updates: List[Update]):
        self._name = name
        self._updates = updates
        self.sync_called = False

    @property
    def name(self) -> str:
        return self._name

    async def sync(self, ss: SelectorStore) -> AsyncGenerator[Update, None]:
        self.sync_called = True
        for update in self._updates:
            yield update

    async def stop(self) -> None:
        pass


class RecordingAsyncInitializer:
    """An async initializer that returns a fixed result and counts calls."""

    def __init__(self, name: str, result: BasisResult):
        self._name = name
        self._result = result
        self.call_count = 0

    @property
    def name(self) -> str:
        return self._name

    async def fetch(self, ss: SelectorStore) -> BasisResult:
        self.call_count += 1
        return self._result


async def _status_reaches(fdv2: AsyncFDv2, state: DataSourceState, timeout: float = 2.0):
    deadline = 0
    while deadline < int(timeout / 0.01):
        if fdv2.data_source_status_provider.status.state == state:
            return
        await asyncio.sleep(0.01)
        deadline += 1


@pytest.mark.asyncio
async def test_async_fdv2_restarts_a_parked_synchronizer(short_park_delays):
    unexpected = Update(state=DataSourceState.INTERRUPTED, unexpected_failure=True)
    primary = _ScriptedAsyncBuilder([
        # The first run reports an unexpected failure.
        [unexpected],
        # The run after the park delivers a flag.
        [_make_valid_update()],
    ])
    # Every run of the fallback reports an unexpected failure.
    fallback = _ScriptedAsyncBuilder([[unexpected]])
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[primary, fallback]))

    states: List[DataSourceState] = []
    fdv2.data_source_status_provider.add_listener(lambda status: states.append(status.state))
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the primary to run again after both synchronizers are parked.
    fdv2.start(asyncio.Event())
    await asyncio.wait_for(flag_seen.wait(), timeout=2)

    # Each synchronizer failed once before the primary ran again.
    assert primary.build_count == 2
    assert fallback.build_count == 1

    # The data system never reported OFF.
    assert DataSourceState.OFF not in states
    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_parks_a_synchronizer_that_fails_to_build(short_park_delays):
    builder = _ScriptedAsyncBuilder([
        # The first build fails.
        RuntimeError("build failed"),
        # The build after the park delivers a flag.
        [_make_valid_update()],
    ])
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[builder]))
    statuses: List[DataSourceStatus] = []
    fdv2.data_source_status_provider.add_listener(statuses.append)
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system with a synchronizer whose first build fails.
    fdv2.start(asyncio.Event())

    # The synchronizer is built again after its park delay and delivers its flag.
    await asyncio.wait_for(flag_seen.wait(), timeout=2)
    assert builder.build_count == 2

    # The status reported the build error.
    assert any(status.error is not None and "build failed" in status.error.message for status in statuses)

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_keeps_running_when_a_synchronizer_stop_raises(short_park_delays):
    builder = _SequenceAsyncBuilder([
        # The first run reports an unexpected failure, and stopping it raises.
        _FailingStopAsyncSynchronizer([Update(state=DataSourceState.INTERRUPTED, unexpected_failure=True)]),
        # The run after the park delivers a flag.
        MockAsyncSynchronizer([_make_valid_update()]),
    ])
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[builder]))
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system with a synchronizer whose stop raises.
    fdv2.start(asyncio.Event())

    # The synchronizer is parked and built again instead of ending the synchronizer loop.
    await asyncio.wait_for(flag_seen.wait(), timeout=2)
    assert builder.build_count == 2
    assert fdv2.data_source_status_provider.status.state == DataSourceState.VALID

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_reset_threshold_resets_the_park_delay(monkeypatch):
    # The park delay starts at 50 ms and doubles with each park, up to the default ceiling.
    monkeypatch.setattr(fdv2_common, "EXTENDED_INITIAL_DELAY", 0.05)
    monkeypatch.setattr(fdv2_common, "_FAILOVER_DELAY", 0.01)
    # Each of the first six runs meets its reset threshold, then reports an unexpected failure.
    failing_run = [
        Update(state=DataSourceState.VALID, reset_threshold_met=True),
        Update(state=DataSourceState.INTERRUPTED, unexpected_failure=True),
    ]
    builder = _ScriptedAsyncBuilder([failing_run] * 6 + [
        # The seventh run delivers a flag.
        [_make_valid_update()],
    ])
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[builder]))
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the seventh run.
    with no_retry_jitter():
        fdv2.start(asyncio.Event())
        # Each park lasts 50 ms. Without the resets, the six parks would last over 3 seconds.
        await asyncio.wait_for(flag_seen.wait(), timeout=2)

    # The synchronizer ran seven times.
    assert builder.build_count == 7
    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_initializer_header_fallback_engages_fdv1():
    """An initializer error carrying X-LD-FD-Fallback engages the FDv1
    fallback synchronizer, and the configured FDv2 synchronizer must not run."""
    init = RecordingAsyncInitializer(
        "hdr-fallback",
        _Fail(error="boom", exception=None, headers={_LD_FD_FALLBACK_HEADER: 'true'}),
    )

    # This FDv2 synchronizer must never run because we fell back during init.
    fdv2_sync = ListAsyncSynchronizer("fdv2-should-not-run", [])

    td_fdv1 = TestDataV2.data_source()
    td_fdv1.update(td_fdv1.flag("fdv1-flag").on(True))

    data_system_config = DataSystemConfig(
        initializers=[MockAsyncInitializerBuilder(init)],  # type: ignore[arg-type]
        synchronizers=[MockAsyncSynchronizerBuilder(fdv2_sync)],  # type: ignore[arg-type]
        fdv1_fallback_synchronizer=td_fdv1.async_builder,
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)

    flag = await fdv2.store.get(FEATURES, "fdv1-flag")
    assert flag is not None
    assert fdv2_sync.sync_called is False

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_initializer_fallback_waits_out_the_fallback_ttl(short_fallback_ttl):
    init = RecordingAsyncInitializer(
        "hdr-fallback-no-fdv1",
        _Fail(error="boom", exception=None, headers={_LD_FD_FALLBACK_HEADER: 'true'}),
    )
    builder = _ScriptedAsyncBuilder([[_make_valid_update()]])
    data_system_config = DataSystemConfig(
        initializers=[MockAsyncInitializerBuilder(init)],  # type: ignore[arg-type]
        synchronizers=[builder],
        fdv1_fallback_synchronizer=None,
    )
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)

    states: List[DataSourceState] = []
    fdv2.data_source_status_provider.add_listener(lambda status: states.append(status.state))
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system with an initializer that requests a fallback to FDv1, which is not configured.
    started = time.monotonic()
    fdv2.start(asyncio.Event())

    # The FDv2 synchronizer runs only once the Fallback TTL has elapsed.
    await asyncio.wait_for(flag_seen.wait(), timeout=2)
    assert time.monotonic() - started >= 0.2

    # The data system never reported OFF.
    assert DataSourceState.OFF not in states
    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_initializer_fallback_uses_the_server_fallback_ttl():
    # The initializer requests a fallback to FDv1 for 1 second.
    init = MockAsyncInitializer(_Fail(
        error="boom",
        exception=None,
        headers={_LD_FD_FALLBACK_HEADER: 'true', _LD_FD_FALLBACK_TTL_HEADER: '1'},
    ))
    builder = _ScriptedAsyncBuilder([[_make_valid_update()]])
    data_system_config = DataSystemConfig(initializers=[MockAsyncInitializerBuilder(init)], synchronizers=[builder])
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system with an initializer that requests a fallback to FDv1, which is not configured.
    started = time.monotonic()
    fdv2.start(asyncio.Event())

    # The FDv2 synchronizer runs once the server's Fallback TTL has elapsed.
    await asyncio.wait_for(flag_seen.wait(), timeout=3)
    # The flag arrived after the 1-second TTL.
    assert time.monotonic() - started >= 1
    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_restarts_after_the_server_fallback_ttl():
    builder = _ScriptedAsyncBuilder([
        # The first run requests a fallback to FDv1 for 200 ms.
        [Update(state=DataSourceState.INTERRUPTED, fallback_to_fdv1=True, fallback_ttl=0.2)],
        # The run after the Fallback TTL delivers a flag.
        [_make_valid_update()],
    ])
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[builder]))

    states: List[DataSourceState] = []
    fdv2.data_source_status_provider.add_listener(lambda status: states.append(status.state))
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system with a synchronizer that requests a fallback to FDv1, which is not configured.
    started = time.monotonic()
    fdv2.start(asyncio.Event())

    # The synchronizer runs again only once the server's Fallback TTL has elapsed.
    await asyncio.wait_for(flag_seen.wait(), timeout=2)
    assert builder.build_count == 2
    assert time.monotonic() - started >= 0.2

    # The data system never reported OFF.
    assert DataSourceState.OFF not in states
    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_keeps_fdv1_running_on_a_repeated_directive():
    # The primary requests a fallback to FDv1.
    primary = _ScriptedAsyncBuilder([[Update(state=DataSourceState.INTERRUPTED, fallback_to_fdv1=True)]])
    fdv1 = _ScriptedAsyncBuilder([[
        # The FDv1 fallback reports another directive, then delivers a flag.
        Update(state=DataSourceState.VALID, fallback_to_fdv1=True),
        _make_valid_update(),
    ]])
    data_system_config = DataSystemConfig(initializers=None, synchronizers=[primary], fdv1_fallback_synchronizer=fdv1)
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the FDv1 fallback to deliver its flag after the second directive.
    fdv2.start(asyncio.Event())
    await asyncio.wait_for(flag_seen.wait(), timeout=2)

    # The FDv1 fallback kept running instead of being restarted.
    assert fdv1.build_count == 1
    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_returns_from_fdv1_when_the_fallback_ttl_ends(monkeypatch):
    monkeypatch.setattr("ldclient.impl.datasystem.async_fdv2._CONDITION_CHECK_INTERVAL", 0.05)
    primary = _ScriptedAsyncBuilder([
        # The first run requests a fallback to FDv1 for 200 ms.
        [Update(state=DataSourceState.INTERRUPTED, fallback_to_fdv1=True, fallback_ttl=0.2)],
        # The run after the fallback ends delivers a flag.
        [_make_valid_update()],
    ])
    # The FDv1 fallback keeps running until it is stopped.
    fdv1 = _ScriptedAsyncBuilder([[Update(state=DataSourceState.VALID)]])
    data_system_config = DataSystemConfig(initializers=None, synchronizers=[primary], fdv1_fallback_synchronizer=fdv1)
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the primary to run again after the Fallback TTL ends.
    fdv2.start(asyncio.Event())
    await asyncio.wait_for(flag_seen.wait(), timeout=2)

    # The FDv1 fallback ran once, and the primary ran again after it.
    assert fdv1.build_count == 1
    assert primary.build_count == 2
    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_falls_back_to_the_next_synchronizer(monkeypatch):
    monkeypatch.setattr("ldclient.impl.datasystem.async_fdv2._CONDITION_CHECK_INTERVAL", 0.05)
    # Each read of the clock is 11 seconds later, past the 10 seconds a synchronizer has to initialize.
    monkeypatch.setattr(fdv2_common, "monotonic_seconds", _SteppingClock(11))
    # The primary reports a normal failure and keeps running.
    primary = _ScriptedAsyncBuilder([[Update(state=DataSourceState.INTERRUPTED)]])
    # The fallback delivers a flag.
    fallback = _ScriptedAsyncBuilder([[_make_valid_update()]])
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[primary, fallback]))
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the fallback condition to move it to the fallback.
    fdv2.start(asyncio.Event())
    await asyncio.wait_for(flag_seen.wait(), timeout=2)

    # Each synchronizer ran once.
    assert primary.build_count == 1
    assert fallback.build_count == 1
    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_recovers_to_the_primary(monkeypatch):
    monkeypatch.setattr("ldclient.impl.datasystem.async_fdv2._CONDITION_CHECK_INTERVAL", 0.05)
    # Each read of the clock is 301 seconds later, past the 5 minutes of health that recovery needs.
    monkeypatch.setattr(fdv2_common, "monotonic_seconds", _SteppingClock(301))
    primary = _ScriptedAsyncBuilder([
        # The first run reports a normal failure and keeps running.
        [Update(state=DataSourceState.INTERRUPTED)],
        # The run after recovery delivers a flag.
        [_make_valid_update()],
    ])
    # The fallback is healthy.
    fallback = _ScriptedAsyncBuilder([[Update(state=DataSourceState.VALID)]])
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=[primary, fallback]))
    flag_seen = asyncio.Event()
    fdv2.flag_change_listeners.add(lambda flag_change: flag_seen.set())

    # Start the data system and wait for the recovery condition to return it to the primary.
    fdv2.start(asyncio.Event())
    await asyncio.wait_for(flag_seen.wait(), timeout=2)

    # The fallback ran once, and the primary ran again after it.
    assert primary.build_count == 2
    assert fallback.build_count == 1
    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_interrupted_without_header_falls_back_to_secondary():
    """An INTERRUPTED update without the fallback header moves to the next
    synchronizer, not to FDv1."""
    primary = ListAsyncSynchronizer(
        "primary",
        [Update(state=DataSourceState.INTERRUPTED, fallback_to_fdv1=False)],
    )
    secondary = ListAsyncSynchronizer(
        "secondary",
        [Update(state=DataSourceState.VALID, fallback_to_fdv1=False)],
    )

    td_fdv1 = TestDataV2.data_source()
    td_fdv1.update(td_fdv1.flag("fdv1-should-not-appear").on(True))

    data_system_config = DataSystemConfig(
        initializers=None,
        synchronizers=[
            MockAsyncSynchronizerBuilder(primary),  # type: ignore[arg-type]
            MockAsyncSynchronizerBuilder(secondary),  # type: ignore[arg-type]
        ],
        fdv1_fallback_synchronizer=td_fdv1.async_builder,
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)

    assert primary.sync_called
    assert secondary.sync_called
    # FDv1 must not have been engaged.
    assert await fdv2.store.get(FEATURES, "fdv1-should-not-appear") is None

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_initializers_run_until_success():
    """Initializers run in order until one succeeds; a failing initializer is
    skipped and the next one is tried."""
    fail_init = RecordingAsyncInitializer("fail", _Fail(error="boom", exception=None))
    success_init = RecordingAsyncInitializer("ok", _Success(_make_valid_basis()))

    # An empty synchronizer that keeps running after initialization.
    sync_mock = MockAsyncSynchronizer()

    data_system_config = DataSystemConfig(
        initializers=[
            MockAsyncInitializerBuilder(fail_init),  # type: ignore[arg-type]
            MockAsyncInitializerBuilder(success_init),  # type: ignore[arg-type]
        ],
        synchronizers=[MockAsyncSynchronizerBuilder(sync_mock)],
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)

    assert fail_init.call_count == 1
    assert success_init.call_count == 1
    assert await fdv2.store.get(FEATURES, "my-flag") is not None

    await fdv2.stop()


@pytest.mark.asyncio
async def test_async_fdv2_initializers_stop_on_first_success():
    """Once an initializer returns a basis with a defined selector, the
    remaining initializers are skipped."""
    first = RecordingAsyncInitializer("first", _Success(_make_valid_basis()))
    second = RecordingAsyncInitializer("second", _Success(_make_valid_basis()))

    data_system_config = DataSystemConfig(
        initializers=[
            MockAsyncInitializerBuilder(first),  # type: ignore[arg-type]
            MockAsyncInitializerBuilder(second),  # type: ignore[arg-type]
        ],
        synchronizers=None,
    )

    ready_event = asyncio.Event()
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)
    fdv2.start(ready_event)

    await asyncio.wait_for(ready_event.wait(), timeout=2)

    assert first.call_count == 1
    assert second.call_count == 0

    await fdv2.stop()


class FakeAsyncStore(AsyncFeatureStore):
    """An async store whose operations can be made to fail on demand."""

    def __init__(self):
        self._data: Dict[VersionedDataKind, Dict[str, dict]] = {FEATURES: {}, SEGMENTS: {}}
        self._inited = False
        self._available = True
        self.fail = False
        self.init_calls: List[Mapping] = []
        self.closed = False

    async def init(self, all_data: Mapping[VersionedDataKind, Mapping[str, dict]]) -> None:
        if self.fail:
            raise RuntimeError("store down")
        self.init_calls.append(all_data)
        self._data = {FEATURES: dict(all_data.get(FEATURES, {})), SEGMENTS: dict(all_data.get(SEGMENTS, {}))}
        self._inited = True

    async def get(self, kind: VersionedDataKind, key: str) -> Optional[Any]:
        if self.fail:
            raise RuntimeError("store down")
        return self._data.get(kind, {}).get(key)

    async def all(self, kind: VersionedDataKind) -> Dict[str, Any]:
        if self.fail:
            raise RuntimeError("store down")
        return dict(self._data.get(kind, {}))

    async def upsert(self, kind: VersionedDataKind, item: dict) -> bool:
        if self.fail:
            raise RuntimeError("store down")
        self._data[kind][item["key"]] = item
        return True

    async def delete(self, kind: VersionedDataKind, key: str, version: int) -> bool:
        return await self.upsert(kind, {"key": key, "version": version, "deleted": True})

    @property
    def initialized(self) -> bool:
        return self._inited

    async def is_initialized(self) -> bool:
        if self.fail:
            raise RuntimeError("store down")
        return self._inited

    async def is_available(self) -> bool:
        return self._available

    def is_monitoring_enabled(self) -> bool:
        return True

    async def close(self) -> None:
        self.closed = True


class StoreWithoutAvailability(AsyncFeatureStore):
    async def init(self, all_data):
        pass

    async def get(self, kind, key):
        return None

    async def all(self, kind):
        return {}

    async def upsert(self, kind, item):
        return True

    async def delete(self, kind, key, version):
        return True

    @property
    def initialized(self) -> bool:
        return True

    async def is_initialized(self) -> bool:
        return True


class StoreWithAvailabilityNoOptIn(StoreWithoutAvailability):
    """Reports availability but does not opt in to monitoring.

    Models a custom store that provides is_available yet omits
    is_monitoring_enabled, which must not turn on availability polling.
    """

    async def is_available(self) -> bool:
        return True


@pytest.mark.asyncio
async def test_is_monitoring_enabled_true_when_store_opts_in():
    wrapper = _AsyncFeatureStoreClientWrapper(FakeAsyncStore(), lambda _s: None)
    assert wrapper.is_monitoring_enabled() is True


@pytest.mark.asyncio
async def test_is_monitoring_enabled_false_without_is_available():
    wrapper = _AsyncFeatureStoreClientWrapper(StoreWithoutAvailability(), lambda _s: None)
    assert wrapper.is_monitoring_enabled() is False


@pytest.mark.asyncio
async def test_is_monitoring_enabled_false_when_store_does_not_opt_in():
    # A store with is_available but no is_monitoring_enabled must not be polled.
    wrapper = _AsyncFeatureStoreClientWrapper(StoreWithAvailabilityNoOptIn(), lambda _s: None)
    assert wrapper.is_monitoring_enabled() is False


@pytest.mark.asyncio
async def test_init_sorts_and_delegates():
    store = FakeAsyncStore()
    wrapper = _AsyncFeatureStoreClientWrapper(store, lambda _s: None)
    await wrapper.init({FEATURES: {}, SEGMENTS: {}})
    assert len(store.init_calls) == 1
    assert wrapper.initialized is True


@pytest.mark.asyncio
async def test_failure_marks_unavailable_polls_and_recovers():
    store = FakeAsyncStore()
    statuses: List[DataStoreStatus] = []
    wrapper = _AsyncFeatureStoreClientWrapper(store, lambda s: statuses.append(s))

    # Make the next operation fail.
    store.fail = True
    store._available = False

    with pytest.raises(RuntimeError):
        await wrapper.get(FEATURES, "flag-a")

    # The wrapper reported unavailability and started a poller.
    assert len(statuses) == 1
    assert statuses[0].available is False

    # Bring the store back; the poller (0.5s interval) should notice and recover.
    store.fail = False
    store._available = True

    for _ in range(40):
        await asyncio.sleep(0.05)
        if len(statuses) >= 2:
            break

    assert len(statuses) == 2
    assert statuses[1].available is True

    await wrapper.close()


@pytest.mark.asyncio
async def test_close_stops_poller_and_closes_inner():
    store = FakeAsyncStore()
    statuses: List[DataStoreStatus] = []
    wrapper = _AsyncFeatureStoreClientWrapper(store, lambda s: statuses.append(s))

    # Trigger an outage so a poller is running.
    store.fail = True
    store._available = False
    with pytest.raises(RuntimeError):
        await wrapper.all(FEATURES)

    assert wrapper._poller is not None

    await wrapper.close()

    assert wrapper._poller is None
    assert store.closed is True


@pytest.mark.asyncio
async def test_successful_ops_pass_through():
    store = FakeAsyncStore()
    wrapper = _AsyncFeatureStoreClientWrapper(store, lambda _s: None)

    await wrapper.upsert(FEATURES, {"key": "flag-a", "version": 1})
    got = await wrapper.get(FEATURES, "flag-a")
    assert got is not None and got["key"] == "flag-a"
    allf = await wrapper.all(FEATURES)
    assert "flag-a" in allf


def test_warns_when_payload_filter_key_is_configured(caplog):
    caplog.set_level(logging.WARNING, logger="ldclient.util")
    AsyncFDv2(AsyncConfig(sdk_key="dummy", payload_filter_key="microservice-1"), DataSystemConfig(initializers=None, synchronizers=None))

    assert any("Payload filtering is not supported with the FDv2 data system" in record.message for record in caplog.records)


def test_does_not_warn_when_payload_filter_key_is_not_configured(caplog):
    caplog.set_level(logging.WARNING, logger="ldclient.util")
    AsyncFDv2(AsyncConfig(sdk_key="dummy"), DataSystemConfig(initializers=None, synchronizers=None))

    assert not any("Payload filtering" in record.message for record in caplog.records)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "result",
    [
        _Success(value=Basis(change_set=_make_valid_basis().change_set, persist=False, environment_id=None, fallback_to_fdv1=True)),
        _Fail(error="boom", exception=None, headers={_LD_FD_FALLBACK_HEADER: 'true'}),
    ],
    ids=["payload", "error"],
)
async def test_async_fdv2_initializer_fallback_without_synchronizers_does_not_engage_fdv1(result):
    # The FDv1 fallback stands in for the configured FDv2 synchronizers, so with none
    # configured the directive must not start it.
    fdv1 = _ScriptedAsyncBuilder([[_make_valid_update()]])
    data_system_config = DataSystemConfig(
        initializers=[MockAsyncInitializerBuilder(RecordingAsyncInitializer("fallback-initializer", result))],  # type: ignore[arg-type]
        synchronizers=None,
        fdv1_fallback_synchronizer=fdv1,
    )
    fdv2 = AsyncFDv2(AsyncConfig(sdk_key="dummy"), data_system_config)

    ready_event = asyncio.Event()
    fdv2.start(ready_event)
    await asyncio.wait_for(ready_event.wait(), timeout=2)

    # The main task ends without spawning a synchronizer task.
    async def background_tasks_finish():
        while fdv2._runner._tasks:
            await asyncio.sleep(0.01)

    await asyncio.wait_for(background_tasks_finish(), timeout=2)
    assert fdv1.build_count == 0
    await fdv2.stop()
