# pylint: disable=missing-docstring

from threading import Event
from typing import Any, Callable, Dict, List, Mapping, Optional

from ldclient.client import Context
from ldclient.config import Config, DataSystemConfig
from ldclient.impl.datasystem import DataAvailability
from ldclient.impl.datasystem.fdv2 import FDv2
from ldclient.integrations.test_data import TestData
from ldclient.interfaces import DataStoreMode, FeatureStore, FlagChange
from ldclient.testing.test_ldclient import make_client
from ldclient.versioned_data_kind import FEATURES, SEGMENTS, VersionedDataKind


class StubFeatureStore(FeatureStore):
    """
    A simple stub implementation of FeatureStore for testing.
    Records all operations and allows inspection of state.
    """

    def __init__(
        self,
        initial_data: Optional[
            Dict[VersionedDataKind, Dict[str, Dict[Any, Any]]]
        ] = None,
    ):
        self._data: Dict[VersionedDataKind, Dict[str, dict]] = {
            FEATURES: {},
            SEGMENTS: {},
        }
        self._initialized = False
        self._available = True
        self._monitoring_enabled = False

        # Track operations for assertions
        self.init_called_count = 0
        self.upsert_calls: List[tuple] = []
        self.delete_calls: List[tuple] = []
        self.get_calls: List[tuple] = []
        self.all_calls: List[VersionedDataKind] = []

        if initial_data:
            self.init(initial_data)

    def init(self, all_data: Mapping[VersionedDataKind, Mapping[str, Dict[Any, Any]]]):
        self.init_called_count += 1
        self._data = {
            FEATURES: dict(all_data.get(FEATURES, {})),
            SEGMENTS: dict(all_data.get(SEGMENTS, {})),
        }
        self._initialized = True

    def get(
        self,
        kind: VersionedDataKind,
        key: str,
        callback: Callable[[Any], Any] = lambda x: x,
    ):
        self.get_calls.append((kind, key))
        item = self._data.get(kind, {}).get(key)
        return callback(item) if item else None

    def all(
        self, kind: VersionedDataKind, callback: Callable[[Any], Any] = lambda x: x
    ):
        self.all_calls.append(kind)
        items = self._data.get(kind, {})
        return {key: callback(value) for key, value in items.items()}

    def delete(self, kind: VersionedDataKind, key: str, version: int) -> bool:
        self.delete_calls.append((kind, key, version))
        existing = self._data.get(kind, {}).get(key)
        if existing and existing.get("version", 0) < version:
            self._data[kind][key] = {"key": key, "version": version, "deleted": True}
            return True
        return False

    def upsert(self, kind: VersionedDataKind, item: dict) -> bool:
        self.upsert_calls.append((kind, item.get("key"), item.get("version")))
        key = item["key"]
        existing = self._data.get(kind, {}).get(key)
        if not existing or existing.get("version", 0) < item.get("version", 0):
            self._data[kind][key] = item
            return True
        return False

    @property
    def initialized(self) -> bool:
        return self._initialized

    def is_available(self) -> bool:
        """For monitoring support"""
        return self._available

    def is_monitoring_enabled(self) -> bool:
        """For monitoring support"""
        return self._monitoring_enabled

    def close(self) -> None:
        pass

    def set_available(self, available: bool):
        """Test helper to simulate availability changes"""
        self._available = available

    def enable_monitoring(self):
        """Test helper to enable monitoring"""
        self._monitoring_enabled = True

    def get_data_snapshot(self) -> Mapping[VersionedDataKind, Mapping[str, dict]]:
        """Test helper to get a snapshot of current data"""
        return {
            FEATURES: dict(self._data[FEATURES]),
            SEGMENTS: dict(self._data[SEGMENTS]),
        }

    def reset_operation_tracking(self):
        """Test helper to reset operation tracking"""
        self.init_called_count = 0
        self.upsert_calls = []
        self.delete_calls = []
        self.get_calls = []
        self.all_calls = []


def test_persistent_store_read_only_mode():
    """Test that READ_ONLY mode reads from store but never writes"""
    # Pre-populate persistent store with a flag
    initial_data = {
        FEATURES: {
            "existing-flag": {
                "key": "existing-flag",
                "version": 1,
                "on": True,
                "variations": [True, False],
                "fallthrough": {"variation": 0},
            }
        },
        SEGMENTS: {},
    }

    persistent_store = StubFeatureStore(initial_data)

    # Create synchronizer that will provide new data
    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("new-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_ONLY,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # Verify data system is initialized and available
    assert fdv2.data_availability.at_least(DataAvailability.REFRESHED)

    # Verify the store was initialized once (by us) but no additional writes happened
    # The persistent store should have been read from, but not written to
    assert persistent_store.init_called_count == 1  # Only our initial setup
    assert len(persistent_store.upsert_calls) == 0  # No upserts in READ_ONLY mode

    fdv2.stop()


def test_persistent_store_read_write_mode():
    """Test that READ_WRITE mode reads from store and writes updates back"""
    # Pre-populate persistent store with a flag
    initial_data = {
        FEATURES: {
            "existing-flag": {
                "key": "existing-flag",
                "version": 1,
                "on": True,
                "variations": [True, False],
                "fallthrough": {"variation": 0},
            }
        },
        SEGMENTS: {},
    }

    persistent_store = StubFeatureStore(initial_data)
    persistent_store.reset_operation_tracking()  # Reset tracking after initial setup

    # Create synchronizer that will provide new data
    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("new-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_WRITE,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # In READ_WRITE mode, the store should be initialized with new data
    assert (
        persistent_store.init_called_count >= 1
    )  # At least one init call for the new data

    # Verify the new flag was written to persistent store
    snapshot = persistent_store.get_data_snapshot()
    assert "new-flag" in snapshot[FEATURES]

    fdv2.stop()


def test_persistent_store_delta_updates_read_write():
    """Test that delta updates are written to persistent store in READ_WRITE mode"""
    persistent_store = StubFeatureStore()

    # Create synchronizer
    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_WRITE,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    # Set up flag change listener to detect the update
    flag_changed = Event()
    change_count = 0

    def listener(flag_change: FlagChange):
        nonlocal change_count
        change_count += 1
        if (
            change_count == 2
        ):  # First change is from initial sync, second is our update
            flag_changed.set()

    fdv2.flag_change_listeners.add(listener)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    persistent_store.reset_operation_tracking()

    # Make a delta update
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(False))

    # Wait for the flag change to propagate
    assert flag_changed.wait(1), "Flag change did not propagate in time"

    # Verify the update was written to persistent store
    assert len(persistent_store.upsert_calls) > 0
    assert any(call[1] == "feature-flag" for call in persistent_store.upsert_calls)

    # Verify the updated flag is in the store
    snapshot = persistent_store.get_data_snapshot()
    assert "feature-flag" in snapshot[FEATURES]
    assert snapshot[FEATURES]["feature-flag"]["on"] is False

    fdv2.stop()


def test_persistent_store_delta_updates_read_only():
    """Test that delta updates are NOT written to persistent store in READ_ONLY mode"""
    persistent_store = StubFeatureStore()

    # Create synchronizer
    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_ONLY,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    # Set up flag change listener to detect the update
    flag_changed = Event()
    change_count = [0]  # Use list to allow modification in nested function

    def listener(flag_change: FlagChange):
        change_count[0] += 1
        if (
            change_count[0] == 2
        ):  # First change is from initial sync, second is our update
            flag_changed.set()

    fdv2.flag_change_listeners.add(listener)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    persistent_store.reset_operation_tracking()

    # Make a delta update
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(False))

    # Wait for the flag change to propagate
    assert flag_changed.wait(1), "Flag change did not propagate in time"

    # Verify NO updates were written to persistent store in READ_ONLY mode
    assert len(persistent_store.upsert_calls) == 0

    fdv2.stop()


def test_persistent_store_with_initializer_and_synchronizer():
    """Test that both initializer and synchronizer data are persisted in READ_WRITE mode"""
    persistent_store = StubFeatureStore()

    # Create initializer with one flag
    td_initializer = TestData.data_source()
    td_initializer.update(td_initializer.flag("init-flag").on(True))

    # Create synchronizer with another flag
    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("sync-flag").on(False))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_WRITE,
        data_store=persistent_store,
        initializers=[td_initializer.builder],
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    # Set up flag change listener to detect when synchronizer data arrives
    sync_flag_arrived = Event()

    def listener(flag_change: FlagChange):
        if flag_change.key == "sync-flag":
            sync_flag_arrived.set()

    fdv2.flag_change_listeners.add(listener)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # Wait for synchronizer to fully initialize
    # The synchronizer does a full data set transfer, so it replaces the initializer data
    assert sync_flag_arrived.wait(1), "Synchronizer data did not arrive in time"

    # The synchronizer flag should be in the persistent store
    # (it replaces the init-flag since synchronizer does a full data set)
    snapshot = persistent_store.get_data_snapshot()
    assert "init-flag" not in snapshot[FEATURES]
    assert "sync-flag" in snapshot[FEATURES]

    fdv2.stop()


def test_persistent_store_delete_operations():
    """Test that delete operations are written to persistent store in READ_WRITE mode"""
    # We'll need to manually trigger a delete via the store
    # This is more of an integration test with the Store class
    from ldclient.impl.datasystem.store import Store
    from ldclient.impl.listeners import Listeners
    from ldclient.interfaces import (
        Change,
        ChangeSet,
        ChangeType,
        IntentCode,
        ObjectKind,
        Selector
    )

    # Pre-populate with a flag
    initial_data = {
        FEATURES: {
            "deletable-flag": {
                "key": "deletable-flag",
                "version": 1,
                "on": True,
                "variations": [True, False],
                "fallthrough": {"variation": 0},
            }
        },
        SEGMENTS: {},
    }

    persistent_store = StubFeatureStore(initial_data)

    store = Store(Listeners(), Listeners())
    store.with_persistence(persistent_store, True, None)

    # First, initialize the store with the data so it's in memory
    init_changeset = ChangeSet(
        intent_code=IntentCode.TRANSFER_FULL,
        changes=[
            Change(
                action=ChangeType.PUT,
                kind=ObjectKind.FLAG,
                key="deletable-flag",
                version=1,
                object={
                    "key": "deletable-flag",
                    "version": 1,
                    "on": True,
                    "variations": [True, False],
                    "fallthrough": {"variation": 0},
                },
            )
        ],
        selector=Selector.no_selector(),
    )
    store.apply(init_changeset, True)

    persistent_store.reset_operation_tracking()

    # Now apply a changeset with a delete
    delete_changeset = ChangeSet(
        intent_code=IntentCode.TRANSFER_CHANGES,
        changes=[
            Change(
                action=ChangeType.DELETE,
                kind=ObjectKind.FLAG,
                key="deletable-flag",
                version=2,
                object=None,
            )
        ],
        selector=Selector.no_selector(),
    )

    store.apply(delete_changeset, True)

    # Verify delete was called on persistent store
    assert len(persistent_store.upsert_calls) > 0
    assert any(call[1] == "deletable-flag" for call in persistent_store.upsert_calls)


def test_data_store_status_provider():
    """Test that data store status provider is correctly initialized"""
    persistent_store = StubFeatureStore()

    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_WRITE,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    # Verify data store status provider exists
    status_provider = fdv2.data_store_status_provider
    assert status_provider is not None

    # Get initial status
    status = status_provider.status
    assert status is not None
    assert status.available is True

    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    fdv2.stop()


def test_data_store_status_monitoring_not_enabled_by_default():
    """Test that monitoring is not enabled by default"""
    persistent_store = StubFeatureStore()

    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_WRITE,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    # Monitoring should not be enabled because the store doesn't support it
    status_provider = fdv2.data_store_status_provider
    assert status_provider.is_monitoring_enabled() is False


def test_data_store_status_monitoring_enabled_when_supported():
    """Test that monitoring is enabled when the store supports it"""
    persistent_store = StubFeatureStore()
    persistent_store.enable_monitoring()

    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_WRITE,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    # Monitoring should be enabled
    status_provider = fdv2.data_store_status_provider
    assert status_provider.is_monitoring_enabled() is True


def test_no_persistent_store_status_provider_without_store():
    """Test that data store status provider exists even without a persistent store"""
    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_WRITE,
        data_store=None,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    # Status provider should exist but not be monitoring
    status_provider = fdv2.data_store_status_provider
    assert status_provider is not None
    assert status_provider.is_monitoring_enabled() is False

    fdv2.start(set_on_ready)
    assert set_on_ready.wait(1), "Data system did not become ready in time"

    fdv2.stop()


def test_persistent_store_outage_recovery_flushes_on_recovery():
    """Test that in-memory store is flushed to persistent store when it recovers from outage"""
    from ldclient.interfaces import DataStoreStatus

    persistent_store = StubFeatureStore()

    # Create synchronizer with initial data
    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_WRITE,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # Verify initial data is in the persistent store
    snapshot = persistent_store.get_data_snapshot()
    assert "feature-flag" in snapshot[FEATURES]
    assert snapshot[FEATURES]["feature-flag"]["on"] is True

    # Reset tracking to isolate recovery behavior
    persistent_store.reset_operation_tracking()

    event = Event()
    fdv2.flag_change_listeners.add(lambda _flag_change: event.set())
    # Simulate a new flag being added while store is "offline"
    # (In reality, the store is still online, but we're testing the recovery mechanism)
    td_synchronizer.update(td_synchronizer.flag("new-flag").on(False))

    # Block until the flag has propagated through the data store
    assert event.wait(1)

    # Now simulate the persistent store coming back online with stale data
    # by triggering the recovery callback directly
    fdv2._persistent_store_outage_recovery(DataStoreStatus(available=True, stale=True))

    # Verify that init was called on the persistent store (flushing in-memory data)
    assert persistent_store.init_called_count > 0, "Store should have been reinitialized"

    # Verify both flags are now in the persistent store
    snapshot = persistent_store.get_data_snapshot()
    assert "feature-flag" in snapshot[FEATURES]
    assert "new-flag" in snapshot[FEATURES]

    fdv2.stop()


def test_persistent_store_outage_recovery_no_flush_when_not_stale():
    """Test that recovery does NOT flush when store comes back online without stale data"""
    from ldclient.interfaces import DataStoreStatus

    persistent_store = StubFeatureStore()

    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_WRITE,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # Reset tracking
    persistent_store.reset_operation_tracking()

    # Simulate store coming back online but NOT stale (data is fresh)
    fdv2._persistent_store_outage_recovery(DataStoreStatus(available=True, stale=False))

    # Verify that init was NOT called (no flush needed)
    assert persistent_store.init_called_count == 0, "Store should not be reinitialized when not stale"

    fdv2.stop()


def test_persistent_store_outage_recovery_no_flush_when_unavailable():
    """Test that recovery does NOT flush when store is unavailable"""
    from ldclient.interfaces import DataStoreStatus

    persistent_store = StubFeatureStore()

    td_synchronizer = TestData.data_source()
    td_synchronizer.update(td_synchronizer.flag("feature-flag").on(True))

    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_WRITE,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[td_synchronizer.builder],
    )

    set_on_ready = Event()
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)
    fdv2.start(set_on_ready)

    assert set_on_ready.wait(1), "Data system did not become ready in time"

    # Reset tracking
    persistent_store.reset_operation_tracking()

    # Simulate store being unavailable (even if marked as stale)
    fdv2._persistent_store_outage_recovery(DataStoreStatus(available=False, stale=True))

    # Verify that init was NOT called (store is not available)
    assert persistent_store.init_called_count == 0, "Store should not be reinitialized when unavailable"

    fdv2.stop()


def test_persistent_store_commit_encodes_data_correctly():
    """Test that Store.commit() properly encodes data before writing to persistent store"""
    from ldclient.impl.datasystem.store import Store
    from ldclient.impl.listeners import Listeners
    from ldclient.interfaces import (
        Change,
        ChangeSet,
        ChangeType,
        IntentCode,
        ObjectKind,
        Selector
    )

    persistent_store = StubFeatureStore()
    store = Store(Listeners(), Listeners())
    store.with_persistence(persistent_store, True, None)

    # Create a flag with raw data
    flag_data = {
        "key": "test-flag",
        "version": 1,
        "on": True,
        "variations": [True, False],
        "fallthrough": {"variation": 0},
    }

    # Apply a changeset to add the flag to the in-memory store
    changeset = ChangeSet(
        intent_code=IntentCode.TRANSFER_FULL,
        changes=[
            Change(
                action=ChangeType.PUT,
                kind=ObjectKind.FLAG,
                key="test-flag",
                version=1,
                object=flag_data,
            )
        ],
        selector=Selector.no_selector(),
    )
    store.apply(changeset, True)

    # Reset tracking
    persistent_store.reset_operation_tracking()

    # Now commit the in-memory store to the persistent store
    err = store.commit()
    assert err is None, "Commit should succeed"

    # Verify that init was called with properly encoded data
    assert persistent_store.init_called_count == 1, "Init should be called once"

    # Verify the data in the persistent store is properly encoded
    snapshot = persistent_store.get_data_snapshot()
    assert "test-flag" in snapshot[FEATURES]

    # The data should be in the encoded format (as a dict with all required fields)
    flag_in_store = snapshot[FEATURES]["test-flag"]
    assert flag_in_store["key"] == "test-flag"
    assert flag_in_store["version"] == 1
    assert flag_in_store["on"] is True


def test_persistent_store_commit_writes_deleted_items():
    """Test that Store.commit() writes deleted items to the persistent store as tombstones"""
    from ldclient.impl.datasystem.store import Store
    from ldclient.impl.listeners import Listeners
    from ldclient.interfaces import (
        Change,
        ChangeSet,
        ChangeType,
        IntentCode,
        ObjectKind,
        Selector
    )

    persistent_store = StubFeatureStore()
    store = Store(Listeners(), Listeners())
    store.with_persistence(persistent_store, True, None)

    store.apply(
        ChangeSet(
            intent_code=IntentCode.TRANSFER_FULL,
            changes=[
                Change(
                    action=ChangeType.PUT,
                    kind=ObjectKind.FLAG,
                    key="kept-flag",
                    version=1,
                    object={"key": "kept-flag", "version": 1, "on": True},
                ),
                Change(
                    action=ChangeType.PUT,
                    kind=ObjectKind.FLAG,
                    key="deleted-flag",
                    version=1,
                    object={"key": "deleted-flag", "version": 1, "on": True},
                ),
                Change(
                    action=ChangeType.PUT,
                    kind=ObjectKind.SEGMENT,
                    key="deleted-segment",
                    version=1,
                    object={"key": "deleted-segment", "version": 1},
                ),
            ],
            selector=Selector.no_selector(),
        ),
        True,
    )
    store.apply(
        ChangeSet(
            intent_code=IntentCode.TRANSFER_CHANGES,
            changes=[
                Change(action=ChangeType.DELETE, kind=ObjectKind.FLAG, key="deleted-flag", version=2),
                Change(action=ChangeType.DELETE, kind=ObjectKind.SEGMENT, key="deleted-segment", version=2),
            ],
            selector=Selector.no_selector(),
        ),
        True,
    )

    # Write the memory store back to the persistent store.
    err = store.commit()

    # The persistent store holds the kept flag and a tombstone for each deleted item.
    assert err is None
    snapshot = persistent_store.get_data_snapshot()
    assert snapshot[FEATURES]["kept-flag"]["version"] == 1
    assert snapshot[FEATURES].get("deleted-flag") == {"key": "deleted-flag", "deleted": True, "version": 2}
    assert snapshot[SEGMENTS].get("deleted-segment") == {"key": "deleted-segment", "deleted": True, "version": 2}


def test_persistent_store_commit_with_no_persistent_store():
    """Test that Store.commit() safely handles the case where there's no persistent store"""
    from ldclient.impl.datasystem.store import Store
    from ldclient.impl.listeners import Listeners

    # Create store without persistent store
    store = Store(Listeners(), Listeners())

    # Commit should succeed but do nothing
    err = store.commit()
    assert err is None, "Commit should succeed even without persistent store"


def test_persistent_store_commit_handles_errors():
    """Test that Store.commit() handles errors from persistent store gracefully"""
    from ldclient.impl.datasystem.store import Store
    from ldclient.impl.listeners import Listeners
    from ldclient.interfaces import (
        Change,
        ChangeSet,
        ChangeType,
        IntentCode,
        ObjectKind,
        Selector
    )

    class FailingFeatureStore(StubFeatureStore):
        """A feature store that always fails on init"""
        def init(self, all_data):
            raise RuntimeError("Simulated persistent store failure")

    persistent_store = FailingFeatureStore()
    store = Store(Listeners(), Listeners())
    store.with_persistence(persistent_store, True, None)

    # Add some data to the in-memory store
    changeset = ChangeSet(
        intent_code=IntentCode.TRANSFER_FULL,
        changes=[
            Change(
                action=ChangeType.PUT,
                kind=ObjectKind.FLAG,
                key="test-flag",
                version=1,
                object={"key": "test-flag", "version": 1, "on": True},
            )
        ],
        selector=Selector.no_selector(),
    )
    store.apply(changeset, True)

    # Commit should return the error without raising
    err = store.commit()
    assert err is not None, "Commit should return error from persistent store"
    assert isinstance(err, RuntimeError)
    assert str(err) == "Simulated persistent store failure"


class ThrowingInitializedStore(StubFeatureStore):
    """A persistent store whose ``initialized`` check raises, to simulate a
    store I/O error (for example a Redis connection failure) during the
    warm-start availability gate."""

    @property
    def initialized(self) -> bool:
        raise RuntimeError("persistent store I/O error")


def test_variation_does_not_throw_when_persistent_store_errors_during_warm_start(caplog):
    """A persistent-store error at the warm-start availability gate must not
    propagate out of the client.

    While a synchronizer is configured but has not yet supplied a basis, the
    availability gate consults the persistent store's initialized state. If that
    query raises, evaluation must degrade to the default value with
    ``CLIENT_NOT_READY`` and ``all_flags_state()`` must return an invalid state,
    rather than raising. This is the sync counterpart to the async fix in #486.
    """
    persistent_store = ThrowingInitializedStore()

    # A synchronizer is configured but the data system is never started, so no
    # basis arrives. This is the warm-start window in which the gate reads the
    # persistent store's initialized state.
    data_system_config = DataSystemConfig(
        data_store_mode=DataStoreMode.READ_ONLY,
        data_store=persistent_store,
        initializers=None,
        synchronizers=[TestData.data_source().builder],
    )
    fdv2 = FDv2(Config(sdk_key="dummy"), data_system_config)

    # The gate itself must not raise: it degrades to DEFAULTS instead.
    assert fdv2.data_availability == DataAvailability.DEFAULTS

    # Drive the same gate through the client and confirm it degrades
    # instead of propagating the error.
    client = make_client()
    try:
        client._data_system = fdv2
        context = Context.from_dict({"key": "user", "kind": "user"})

        assert client.variation("flag-key", context, default="default-value") == "default-value"

        detail = client.variation_detail("flag-key", context, default="default-value")
        assert detail.value == "default-value"
        assert detail.reason == {"kind": "ERROR", "errorKind": "CLIENT_NOT_READY"}
        assert detail.is_default_value is True

        assert client.all_flags_state(context).valid is False
    finally:
        client.close()

    assert any(
        "Error checking persistent store readiness" in record.message
        for record in caplog.records
        if record.levelname == "ERROR"
    )


def test_persistent_store_close_logs_and_swallows_error(caplog):
    """A persistent-store close error is logged as a warning, not raised."""
    from ldclient.impl.datasystem.store import Store
    from ldclient.impl.listeners import Listeners

    class ClosingFailsStore(StubFeatureStore):
        def close(self):
            raise RuntimeError("close boom")

    store = Store(Listeners(), Listeners())
    store.with_persistence(ClosingFailsStore(), True, None)

    # close() must log the error rather than raise it.
    store.close()

    assert any(
        "Error closing the persistent store" in record.message
        for record in caplog.records
        if record.levelname == "WARNING"
    )
