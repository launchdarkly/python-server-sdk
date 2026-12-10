"""
Store implementation for FDv2 data system.

This module provides a dual-mode persistent/in-memory store that serves requests for data
from the evaluation algorithm. It manages both in-memory and persistent storage, handling
ChangeSet applications and flag change notifications.
"""

import threading
from collections import defaultdict
from typing import Any, Callable, Dict, List, Optional, Set

from ldclient.impl.dependency_tracker import (
    DependencyTracker,
    ExternalDependencies,
    KindAndKey
)
from ldclient.impl.listeners import Listeners
from ldclient.impl.model.entity import ModelEntity
from ldclient.impl.rwlock import ReadWriteLock
from ldclient.impl.util import log
from ldclient.interfaces import (
    Change,
    ChangeSet,
    ChangeType,
    DataStoreStatusProvider,
    FeatureStore,
    FlagChange,
    IntentCode,
    ObjectKind,
    ReadOnlyStore,
    Selector
)
from ldclient.versioned_data_kind import FEATURES, SEGMENTS, VersionedDataKind

Collections = Dict[VersionedDataKind, Dict[str, dict]]


def _decode(kind: VersionedDataKind, item: Any) -> Any:
    """Decode a dict item into a model object; return non-dict items unchanged."""
    return kind.decode(item) if isinstance(item, dict) else item


class InMemoryFeatureStore(ReadOnlyStore):
    """
    The default feature store implementation, which holds all data in a
    thread-safe data structure in memory.
    """

    def __init__(self):
        """Constructs an instance of InMemoryFeatureStore."""
        self._lock = ReadWriteLock()
        self._initialized = False
        self._items = defaultdict(dict)

    def get(
        self,
        kind: VersionedDataKind,
        key: str,
        callback: Callable[[Any], Any] = lambda x: x,
    ) -> Any:
        with self._lock.read():
            items_of_kind = self._items[kind]
            item = items_of_kind.get(key)
            if item is None:
                log.debug(
                    "Attempted to get missing key %s in '%s', returning None",
                    key,
                    kind.namespace,
                )
                return callback(None)
            if "deleted" in item and item["deleted"]:
                log.debug(
                    "Attempted to get deleted key %s in '%s', returning None",
                    key,
                    kind.namespace,
                )
                return callback(None)
            return callback(item)

    def all(self, kind: VersionedDataKind, callback: Callable[[Any], Any] = lambda x: x) -> Any:
        with self._lock.read():
            items_of_kind = self._items[kind]
            return callback(
                dict(
                    (k, i)
                    for k, i in items_of_kind.items()
                    if ("deleted" not in i) or not i["deleted"]
                )
            )

    def all_including_deleted(self, kind: VersionedDataKind, callback: Callable[[Any], Any] = lambda x: x) -> Any:
        """
        Returns all items of a kind, including deleted items. A deleted item is
        a placeholder that keeps the version of the deletion.
        """
        with self._lock.read():
            return callback(dict(self._items[kind]))

    def set_basis(self, collections: Collections) -> bool:
        """
        Initializes the store with a full set of data, replacing any existing data.
        """
        all_decoded = self.__decode_collection(collections)
        if all_decoded is None:
            return False

        try:
            with self._lock.write():
                self._items.clear()
                self._items.update(all_decoded)
                self._initialized = True
        except Exception as e:
            log.error("Failed applying set_basis", exc_info=e)
            return False

        return True

    def apply_delta(self, collections: Collections) -> bool:
        """
        Applies a delta update to the store.
        """
        all_decoded = self.__decode_collection(collections)
        if all_decoded is None:
            return False

        try:
            with self._lock.write():
                for kind, kind_data in all_decoded.items():
                    items_of_kind = self._items[kind]
                    for key, item in kind_data.items():
                        items_of_kind[key] = item
                        log.debug(
                            "Updated %s in '%s' to version %d", key, kind.namespace, item["version"]
                        )
        except Exception as e:
            log.error("Failed applying apply_delta", exc_info=e)
            return False

        return True

    def __decode_collection(self, collections: Collections) -> Optional[Dict[VersionedDataKind, Dict[str, Any]]]:
        try:
            all_decoded = {}
            for kind in collections:
                collection = collections[kind]
                items_decoded = {}
                for key in collection:
                    items_decoded[key] = kind.decode(collection[key])
                all_decoded[kind] = items_decoded

            return all_decoded
        except Exception as e:
            log.error("Failed decoding collection.", exc_info=e)
            return None

    @property
    def initialized(self) -> bool:
        """
        Indicates whether the store has been initialized with data.
        """
        with self._lock.read():
            return self._initialized


class _StoreBase:
    """
    Shared, store-agnostic engine for the FDv2 store.

    The store is dual-mode: at any moment one of two stores is active, in-memory
    or persistent. Once the in-memory store has data (from an initializer or a
    synchronizer), reads serve from memory and the persistent store is no longer
    read from.

    This base owns the in-memory store, dependency tracking, listeners, and the
    active-store swap. It holds no persistent store of its own.
    """

    def __init__(
        self,
        flag_change_listeners: Listeners,
        change_set_listeners: Listeners,
    ):
        """
        Initialize a new store.

        Args:
            flag_change_listeners: Listeners for flag change events
            change_set_listeners: Listeners for changeset events
        """
        # Source of truth for flag evaluations once initialized
        self._memory_store = InMemoryFeatureStore()

        # Used to track dependencies between items in the store
        self._dependency_tracker = DependencyTracker()

        # A second dependency graph, such as the override layer's, whose items may depend on
        # items in this store. Set once at construction of the data system, before any data.
        self._external_dependencies: Optional[ExternalDependencies] = None

        # Listeners for events
        self._flag_change_listeners = flag_change_listeners
        self._change_set_listeners = change_set_listeners

        # Points to the active store. Swapped upon initialization.
        self._active_store: ReadOnlyStore = self._memory_store

        # Identifies the current data
        self._selector = Selector.no_selector()

        # Thread synchronization
        self._lock = threading.RLock()

    def set_external_dependencies(self, dependencies: Optional[ExternalDependencies]) -> None:
        """
        Registers a second dependency graph whose items may depend on items in this store. A
        change to an item in this store then also notifies the external items that depend on
        it, directly or through any chain of dependencies in either graph.
        """
        with self._lock:
            self._external_dependencies = dependencies

    def _add_affected_items(self, items_out: Set[KindAndKey], initial_modified_item: KindAndKey) -> None:
        """
        Adds the item and everything that depends on it to the set, following this store's
        dependency graph and the external one. Every item reached through either graph is
        expanded through both, so a dependency chain may cross between them any number of times.
        """
        external = self._external_dependencies
        if external is None:
            self._dependency_tracker.add_affected_items(items_out, initial_modified_item)
            return

        pending: List[KindAndKey] = [initial_modified_item]
        while pending:
            current = pending.pop()
            # Each graph gets its own working set: a tracker does not expand an item that is
            # already present, so sharing one set would stop the second graph at the start.
            via_store: Set[KindAndKey] = set()
            self._dependency_tracker.add_affected_items(via_store, current)
            via_external: Set[KindAndKey] = set()
            external.add_affected_items(via_external, current)
            for reached in via_store | via_external:
                if reached not in items_out:
                    items_out.add(reached)
                    pending.append(reached)

    def selector(self) -> Selector:
        """Returns the current selector."""
        with self._lock:
            return self._selector

    def _on_memory_store_active(self) -> None:
        """
        Called after the memory store becomes the active store. Subclasses use
        this to react to the persistent store no longer being read from. The
        default does nothing.
        """
        pass

    def _set_basis(
        self, collections: Collections, selector: Selector
    ) -> bool:
        """
        Set the basis of the store. Any existing data is discarded.

        Args:
            collections: The new basis data
            selector: The selector identifying the data

        Returns:
            True if the in-memory store was updated, False if it was not.
        """
        # Take snapshot for change detection if we have flag listeners
        old_data: Optional[Collections] = None
        if self._flag_change_listeners.has_listeners():
            old_data = {}
            for kind in [FEATURES, SEGMENTS]:
                old_data[kind] = self._memory_store.all(kind, lambda x: x)

        ok = self._memory_store.set_basis(collections)
        if ok is False:
            return False

        # Update dependency tracker
        self._reset_dependency_tracker(collections)

        # Update state
        self._selector = selector if selector is not None else Selector.no_selector()

        # Switch to memory store as active
        self._active_store = self._memory_store

        # In-memory store is now authoritative. The subclass reacts here (e.g. by
        # disabling the persistent-store cache) before the caller persists.
        self._on_memory_store_active()

        # Send change events if we had listeners
        if old_data is not None:
            affected_items = self._compute_changed_items_for_full_data_set(
                old_data, collections
            )
            self._send_change_events(affected_items)

        return True

    def _apply_delta(
        self, collections: Collections, selector: Selector
    ) -> bool:
        """
        Apply a delta update to the store.

        Args:
            collections: The delta changes
            selector: The selector identifying the data

        Returns:
            True if the in-memory store was updated, False if it was not.
        """
        ok = self._memory_store.apply_delta(collections)
        if ok is False:
            return False

        has_listeners = self._flag_change_listeners.has_listeners()
        affected_items: Set[KindAndKey] = set()

        for kind in collections:
            collection = collections[kind]
            for key in collection:
                item = collection[key]
                self._dependency_tracker.update_dependencies_from(
                    kind, key, item
                )
                if has_listeners:
                    self._add_affected_items(
                        affected_items, KindAndKey(kind=kind, key=key)
                    )

        # Update state
        self._selector = selector if selector is not None else Selector.no_selector()

        # Send change events
        if affected_items:
            self._send_change_events(affected_items)

        return True

    def _changes_to_store_data(self, changes: List[Change]) -> Collections:
        """
        Convert a list of Changes to the pre-existing format used by FeatureStore.

        Args:
            changes: List of changes to convert

        Returns:
            Mapping suitable for FeatureStore operations.
        """
        all_data: Collections = {
            FEATURES: {},
            SEGMENTS: {},
        }

        for change in changes:
            kind = FEATURES if change.kind == ObjectKind.FLAG else SEGMENTS
            if change.action == ChangeType.PUT and change.object is not None:
                all_data[kind][change.key] = change.object
            if change.action == ChangeType.DELETE:
                all_data[kind][change.key] = {'key': change.key, 'deleted': True, 'version': change.version}

        return all_data

    def _reset_dependency_tracker(self, all_data: Collections) -> None:
        """Reset dependency tracker with new full data set."""
        self._dependency_tracker.reset()
        for kind, items in all_data.items():
            for key, item in items.items():
                self._dependency_tracker.update_dependencies_from(kind, key, item)

    def _send_change_events(self, affected_items: Set[KindAndKey]) -> None:
        """Send flag change events for affected items."""
        for item in affected_items:
            if item.kind == FEATURES:
                self._flag_change_listeners.notify(FlagChange(item.key))

    def _compute_changed_items_for_full_data_set(
        self,
        old_data: Collections,
        new_data: Collections,
    ) -> Set[KindAndKey]:
        """Compute which items changed between old and new data sets."""
        affected_items: Set[KindAndKey] = set()

        for kind in [FEATURES, SEGMENTS]:
            old_items = old_data.get(kind, {})
            new_items = new_data.get(kind, {})

            # Get all keys from both old and new data
            all_keys = set(old_items.keys()) | set(new_items.keys())

            for key in all_keys:
                old_item = old_items.get(key)
                new_item = new_items.get(key)

                # If either is missing or versions differ, it's a change
                if old_item is None or new_item is None:
                    self._add_affected_items(
                        affected_items, KindAndKey(kind=kind, key=key)
                    )
                elif old_item.get("version", 0) != new_item.get("version", 0):
                    self._add_affected_items(
                        affected_items, KindAndKey(kind=kind, key=key)
                    )

        return affected_items

    def get_active_store(self) -> ReadOnlyStore:
        """Get the currently active store for reading data."""
        with self._lock:
            return self._active_store

    def is_initialized(self) -> bool:
        """Check if the active store is initialized."""
        return self.get_active_store().initialized

    def is_memory_initialized(self) -> bool:
        """Check if data has been applied to the in-memory store."""
        return self._memory_store.initialized


class Store(_StoreBase):
    """
    Store is a dual-mode persistent/in-memory store that persists synchronously.

    At any given moment one of two stores is active: in-memory, or persistent.
    Once the in-memory store has data (either from initializers or a
    synchronizer), the persistent store is no longer read from. From that point
    forward, calls to get data will serve from the memory store.
    """

    def __init__(
        self,
        flag_change_listeners: Listeners,
        change_set_listeners: Listeners,
    ):
        super().__init__(flag_change_listeners, change_set_listeners)

        self._persistent_store: Optional[FeatureStore] = None
        self._persistent_store_status_provider: Optional[DataStoreStatusProvider] = None
        self._persistent_store_writable = False

        # True if the data in the memory store may be written to the persistent
        # store. Set on each successful apply from its persist flag.
        self._persist = False

        # True after close. A listener can close the store while apply notifies it. The
        # change set that apply is processing is then not written to the closed persistent store.
        self._closed = False

    def with_persistence(
        self,
        persistent_store: FeatureStore,
        writable: bool,
        status_provider: Optional[DataStoreStatusProvider] = None,
    ) -> "Store":
        """
        Configure the store with a persistent store for read-only or read-write access.

        Args:
            persistent_store: The persistent store implementation
            writable: Whether the persistent store should be written to
            status_provider: Optional status provider for the persistent store

        Returns:
            Self for method chaining
        """
        with self._lock:
            self._persistent_store = persistent_store
            self._persistent_store_writable = writable
            self._persistent_store_status_provider = status_provider

            # Initially use persistent store as active until memory store has data
            self._active_store = persistent_store

        return self

    def apply(self, change_set: ChangeSet, persist: bool) -> None:
        """
        Apply a changeset to the in-memory store and, if configured, the
        persistent store.

        Args:
            change_set: The changeset to apply
            persist: Whether the changes should be persisted to the persistent store
        """
        collections = self._changes_to_store_data(change_set.changes)

        applied = False
        is_full = False

        with self._lock:
            try:
                if change_set.intent_code == IntentCode.TRANSFER_FULL:
                    applied = self._set_basis(collections, change_set.selector)
                    is_full = True
                elif change_set.intent_code == IntentCode.TRANSFER_CHANGES:
                    applied = self._apply_delta(collections, change_set.selector)
                elif change_set.intent_code == IntentCode.TRANSFER_NONE:
                    # No-op, no changes to apply
                    return

                # Notify changeset listeners
                self._change_set_listeners.notify(change_set)

                if applied:
                    # Memory now holds this data, so it may be persisted.
                    self._persist = persist

                    # Persist synchronously, inline under the lock
                    if self._should_persist():
                        store = self._persistent_store
                        assert store is not None
                        if is_full:
                            store.init(collections)
                        else:
                            for kind in collections:
                                kind_data = collections[kind]
                                for key in kind_data:
                                    store.upsert(kind, kind_data[key])

            except Exception as e:
                # Log error but don't re-raise - matches Go behavior
                log.error("Store: couldn't apply changeset: %s", str(e))

    def _should_persist(self) -> bool:
        """Returns whether data should be persisted to the persistent store."""
        return (
            not self._closed
            and self._persist
            and self._persistent_store is not None
            and self._persistent_store_writable
        )

    def _on_memory_store_active(self) -> None:
        # In-memory store is now authoritative. Replace the persistent-store
        # cache with a no-op so we don't hold a duplicate copy of every flag.
        # Done before the persist step so the wrapper's init can skip its decode
        # loop now that the cache is disabled.
        if self._persistent_store is not None and hasattr(
            self._persistent_store, "disable_cache"
        ):
            try:
                self._persistent_store.disable_cache()  # type: ignore[attr-defined]
            except Exception as e:
                log.warning("Failed to disable persistent store cache: %s", e)

    def commit(self) -> Optional[Exception]:
        """
        Commit persists the data in the memory store to the persistent store, if configured.

        Returns:
            Exception if commit failed, None otherwise
        """
        def __mapping_from_kind(kind: VersionedDataKind) -> Callable[[Dict[str, ModelEntity]], Dict[str, Dict[str, Any]]]:
            def __mapping(data: Dict[str, ModelEntity]) -> Dict[str, Dict[str, Any]]:
                return {k: kind.encode(v) for k, v in data.items()}

            return __mapping

        with self._lock:
            if self._should_persist():
                store = self._persistent_store
                assert store is not None
                try:
                    # Get all data from memory store and write to persistent store.
                    # Include the deleted items, so that the persistent store keeps
                    # the version of each deletion and an older update cannot add
                    # the item again.
                    all_data: Collections = {}
                    for kind in [FEATURES, SEGMENTS]:
                        all_data[kind] = self._memory_store.all_including_deleted(kind, __mapping_from_kind(kind))
                    store.init(all_data)
                except Exception as e:
                    return e
        return None

    def close(self) -> None:
        """Close the store and any persistent store if configured."""
        with self._lock:
            self._closed = True
            if self._persistent_store is not None:
                try:
                    # Most FeatureStore implementations don't have close methods
                    # but we'll try to call it if it exists
                    close = getattr(self._persistent_store, "close", None)
                    if callable(close):
                        close()
                except Exception as e:
                    log.warning("Error closing the persistent store: %s", e)

    def get_data_store_status_provider(self) -> Optional[DataStoreStatusProvider]:
        """Get the data store status provider for the persistent store, if configured."""
        with self._lock:
            return self._persistent_store_status_provider
