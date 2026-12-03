"""
Tests for the override layer, the overlay at the store read boundary, and the sink that applies
snapshots and notifies flag change listeners.
"""
import logging
import threading
from typing import Any, Dict, List, Optional

import pytest

from ldclient.impl.datasystem.store import InMemoryFeatureStore
from ldclient.impl.dependency_tracker import KindAndKey
from ldclient.impl.overrides import (
    AsyncOverrideStoreView,
    OverrideLayer,
    OverrideSinkImpl,
    OverrideStoreView
)
from ldclient.testing.builders import (
    FlagBuilder,
    FlagRuleBuilder,
    SegmentBuilder,
    make_clause_matching_segment_key
)
from ldclient.versioned_data_kind import FEATURES, SEGMENTS


class FakeBaseStore:
    """A minimal read-only store with controllable contents, initialization state, and failures."""

    def __init__(self, flags: Optional[Dict[str, Any]] = None, segments: Optional[Dict[str, Any]] = None, initialized: bool = True):
        self.flags = dict(flags or {})
        self.segments = dict(segments or {})
        self._initialized = initialized
        self.fail_all = False

    def _items(self, kind):
        return self.flags if kind == FEATURES else self.segments

    def get(self, kind, key, callback=lambda x: x):
        return callback(self._items(kind).get(key))

    def all(self, kind, callback=lambda x: x):
        if self.fail_all:
            raise RuntimeError("store failure")
        return callback(dict(self._items(kind)))

    @property
    def initialized(self) -> bool:
        return self._initialized


class FakeAsyncBaseStore:
    def __init__(self, base: FakeBaseStore):
        self._base = base

    async def get(self, kind, key):
        return self._base.get(kind, key)

    async def all(self, kind):
        return self._base.all(kind)


def flag(key: str, version: int = 1):
    return FlagBuilder(key).version(version).on(True).variations(False, True).fallthrough_variation(1).off_variation(0).build()


def segment(key: str, version: int = 1):
    return SegmentBuilder(key).version(version).build()


# ---------------------------------------------------------------------------
# Layer
# ---------------------------------------------------------------------------

def test_layer_marks_copies_without_mutating_source():
    layer = OverrideLayer()
    f = flag('flag1', 2)
    s = segment('segment1', 3)
    layer.set_all({'flag1': f}, {'segment1': s})

    assert f.is_override is False
    assert s.is_override is False
    stored_flag = layer.get(FEATURES, 'flag1')
    assert stored_flag is not None
    assert stored_flag.is_override is True
    assert stored_flag.version == 2
    stored_segment = layer.get(SEGMENTS, 'segment1')
    assert stored_segment is not None
    assert stored_segment.is_override is True


def test_layer_decodes_dictionaries_and_marks_them():
    layer = OverrideLayer()
    layer.set_all({'flag1': flag('flag1').to_json_dict()}, {'segment1': segment('segment1').to_json_dict()})
    stored_flag = layer.get(FEATURES, 'flag1')
    assert stored_flag is not None
    assert stored_flag.is_override is True
    assert stored_flag.on is True
    stored_segment = layer.get(SEGMENTS, 'segment1')
    assert stored_segment is not None
    assert stored_segment.is_override is True


def test_layer_rejects_invalid_definitions_and_keeps_its_contents():
    layer = OverrideLayer()
    layer.set_all({'flag1': flag('flag1')}, {})
    with pytest.raises(ValueError):
        layer.set_all({'flag2': {'key': 'flag2', 'version': 'not a number'}}, {})
    assert layer.get(FEATURES, 'flag1') is not None
    assert layer.get(FEATURES, 'flag2') is None
    with pytest.raises(ValueError):
        layer.set_all({}, {'seg': {'key': 'seg', 'version': 1, 'included': 'not a list'}})
    assert layer.get(FEATURES, 'flag1') is not None


@pytest.mark.parametrize(
    'flags,segments',
    [
        ({'a': flag('b')}, {}),
        ({'a': flag('b').to_json_dict()}, {}),
        ({}, {'s': segment('t')}),
        ({}, {'s': segment('t').to_json_dict()}),
    ],
    ids=['flag model', 'flag dict', 'segment model', 'segment dict'],
)
def test_layer_rejects_a_definition_whose_key_differs_from_its_mapping_key(flags, segments):
    layer = OverrideLayer()
    layer.set_all({'flag1': flag('flag1')}, {})
    with pytest.raises(ValueError, match='the key of each definition must be its key in the snapshot'):
        layer.set_all(flags, segments)
    assert list(layer.all(FEATURES).keys()) == ['flag1']
    assert layer.all(SEGMENTS) == {}


def snapshot_with_deleted_item(kind, as_model: bool):
    """
    A snapshot that changes the entries flag1 and segment1 to version 2 and adds an item of the
    given kind, named deleted-key, that is marked as deleted, as a model object or in its JSON
    dictionary form. Because the snapshot changes the other entries too, applying any part of it
    would show.
    """
    data = {'key': 'deleted-key', 'version': 2, 'deleted': True}
    deleted = {'deleted-key': kind.decode(data) if as_model else data}
    flags = {'flag1': flag('flag1', 2), **(deleted if kind == FEATURES else {})}
    segments = {'segment1': segment('segment1', 2), **(deleted if kind == SEGMENTS else {})}
    return flags, segments


def deleted_item_message(kind) -> str:
    return '%s "deleted-key" is marked as deleted; an override is removed by leaving it out of the snapshot' % ('flag' if kind == FEATURES else 'segment')


@pytest.mark.parametrize('as_model', [False, True], ids=['dict', 'model'])
@pytest.mark.parametrize('kind', [FEATURES, SEGMENTS], ids=['flag', 'segment'])
def test_layer_rejects_a_snapshot_that_holds_a_deleted_item_and_keeps_its_contents(kind, as_model):
    layer = OverrideLayer()
    layer.set_all({'flag1': flag('flag1')}, {'segment1': segment('segment1')})
    flags, segments = snapshot_with_deleted_item(kind, as_model)

    with pytest.raises(ValueError) as e:
        layer.set_all(flags, segments)

    assert str(e.value) == deleted_item_message(kind)
    assert layer.get(FEATURES, 'flag1').version == 1
    assert layer.get(SEGMENTS, 'segment1').version == 1
    assert layer.get(kind, 'deleted-key') is None


def test_layer_accepts_definitions_marked_as_not_deleted():
    layer = OverrideLayer()
    layer.set_all({'flag1': dict(flag('flag1').to_json_dict(), deleted=False)}, {'segment1': dict(segment('segment1').to_json_dict(), deleted=False)})
    stored_flag = layer.get(FEATURES, 'flag1')
    assert stored_flag is not None
    assert stored_flag.on is True
    assert layer.get(SEGMENTS, 'segment1') is not None


def test_layer_replacement_semantics():
    layer = OverrideLayer()
    assert layer.is_empty is True
    assert layer.get(FEATURES, 'flag1') is None

    layer.set_all({'flag1': flag('flag1')}, {})
    assert layer.is_empty is False
    assert layer.get(FEATURES, 'flag1') is not None

    # A replacement is a full snapshot: entries absent from it are removed.
    layer.set_all({'flag2': flag('flag2')}, {})
    assert layer.get(FEATURES, 'flag1') is None
    assert layer.get(FEATURES, 'flag2') is not None

    layer.set_all({}, {})
    assert layer.is_empty is True
    assert layer.get(FEATURES, 'flag2') is None


def test_layer_set_all_returns_previous_and_current_contents():
    layer = OverrideLayer()
    previous, current = layer.set_all({'flag1': flag('flag1')}, {'seg': segment('seg')})
    assert previous == {FEATURES: {}, SEGMENTS: {}}
    assert list(current[FEATURES].keys()) == ['flag1']
    assert list(current[SEGMENTS].keys()) == ['seg']
    previous, current = layer.set_all({}, {})
    assert list(previous[FEATURES].keys()) == ['flag1']
    assert current == {FEATURES: {}, SEGMENTS: {}}


def test_layer_all_returns_entries_of_a_kind():
    layer = OverrideLayer()
    layer.set_all({'a': flag('a'), 'b': flag('b')}, {'s': segment('s')})
    assert sorted(layer.all(FEATURES).keys()) == ['a', 'b']
    assert list(layer.all(SEGMENTS).keys()) == ['s']
    assert all(item.is_override for item in layer.all(FEATURES).values())


# ---------------------------------------------------------------------------
# Overlay
# ---------------------------------------------------------------------------

def test_layer_add_affected_items_reaches_the_entries_that_depend_on_an_item():
    top = FlagBuilder('top').version(1).on(True).variations(True, False).fallthrough_variation(0).prerequisite('mid', 0).build()
    mid = FlagBuilder('mid').version(1).on(True).variations(True, False).fallthrough_variation(1).rules(
        FlagRuleBuilder().id('r').variation(0).clauses(make_clause_matching_segment_key('seg')).build()
    ).build()
    layer = OverrideLayer()
    layer.set_all({'top': top, 'mid': mid, 'other': flag('other')}, {})

    # The segment is not an override entry; the chain still starts from it.
    affected = set()
    layer.add_affected_items(affected, KindAndKey(kind=SEGMENTS, key='seg'))
    assert affected == {KindAndKey(SEGMENTS, 'seg'), KindAndKey(FEATURES, 'mid'), KindAndKey(FEATURES, 'top')}

    affected = set()
    layer.add_affected_items(affected, KindAndKey(kind=FEATURES, key='other'))
    assert affected == {KindAndKey(FEATURES, 'other')}


def test_layer_dependency_graph_follows_each_replacement():
    top = FlagBuilder('top').version(1).on(True).variations(True, False).fallthrough_variation(0).prerequisite('leaf', 0).build()
    layer = OverrideLayer()
    layer.set_all({'top': top}, {})
    affected = set()
    layer.add_affected_items(affected, KindAndKey(kind=FEATURES, key='leaf'))
    assert affected == {KindAndKey(FEATURES, 'leaf'), KindAndKey(FEATURES, 'top')}

    layer.set_all({}, {})
    affected = set()
    layer.add_affected_items(affected, KindAndKey(kind=FEATURES, key='leaf'))
    assert affected == {KindAndKey(FEATURES, 'leaf')}


def test_overlay_get_precedence():
    base = FakeBaseStore(flags={'both': flag('both', 1), 'base-only': flag('base-only', 1)})
    layer = OverrideLayer()
    layer.set_all({'both': flag('both', 99), 'override-only': flag('override-only', 1)}, {})
    overlay = OverrideStoreView(base, layer)

    item = overlay.get(FEATURES, 'both')
    assert item.version == 99
    assert item.is_override is True

    item = overlay.get(FEATURES, 'base-only')
    assert item.is_override is False

    item = overlay.get(FEATURES, 'override-only')
    assert item.is_override is True

    assert overlay.get(FEATURES, 'nowhere') is None
    assert overlay.get(FEATURES, 'both', lambda x: x.version) == 99


def test_overlay_get_serves_overrides_from_uninitialized_base():
    base = FakeBaseStore(initialized=False)
    layer = OverrideLayer()
    layer.set_all({'flag1': flag('flag1')}, {})
    overlay = OverrideStoreView(base, layer)
    item = overlay.get(FEATURES, 'flag1')
    assert item.is_override is True
    assert overlay.initialized is False


def test_overlay_get_all_union():
    memory = InMemoryFeatureStore()
    memory.set_basis({
        FEATURES: {
            'both': flag('both', 1).to_json_dict(),
            'base-only': flag('base-only', 1).to_json_dict(),
            'tombstone': {'key': 'tombstone', 'version': 5, 'deleted': True},
        },
        SEGMENTS: {},
    })
    layer = OverrideLayer()
    layer.set_all({'both': flag('both', 99), 'tombstone': flag('tombstone', 1), 'override-only': flag('override-only', 1)}, {})
    overlay = OverrideStoreView(memory, layer)

    items = overlay.all(FEATURES)
    assert sorted(items.keys()) == ['base-only', 'both', 'override-only', 'tombstone']
    assert items['both'].version == 99
    assert items['both'].is_override is True
    assert items['base-only'].is_override is False
    assert items['tombstone'].is_override is True, "an override wins over a deleted item"
    assert items['override-only'].is_override is True
    assert overlay.all(FEATURES, lambda x: len(x)) == 4


def test_overlay_get_all_with_empty_layer_is_passthrough():
    base = FakeBaseStore(flags={'flag1': flag('flag1')})
    overlay = OverrideStoreView(base, OverrideLayer())
    assert list(overlay.all(FEATURES).keys()) == ['flag1']
    base.fail_all = True
    with pytest.raises(RuntimeError):
        overlay.all(FEATURES)


def test_overlay_get_all_propagates_a_base_failure_when_the_layer_holds_entries():
    # The layer's entries alone would look like a complete result to a caller such as the
    # all-flags state, so the failure propagates as it does without the overlay. A per-key read
    # still serves the override.
    base = FakeBaseStore()
    base.fail_all = True
    layer = OverrideLayer()
    layer.set_all({'override-1': flag('override-1', 1)}, {})
    overlay = OverrideStoreView(base, layer)
    with pytest.raises(RuntimeError):
        overlay.all(FEATURES)
    assert overlay.get(FEATURES, 'override-1').is_override is True


def test_overlay_get_all_keeps_a_missing_base_result_missing():
    # A store returns no result when it cannot read. The overlay does not turn that into the
    # layer's entries alone.
    class NoResultStore(FakeBaseStore):
        def all(self, kind, callback=lambda x: x):
            return callback(None)

    layer = OverrideLayer()
    layer.set_all({'override-1': flag('override-1', 1)}, {})
    assert OverrideStoreView(NoResultStore(), layer).all(FEATURES) is None


def test_overlay_initialized_follows_the_base():
    base = FakeBaseStore(initialized=True)
    overlay = OverrideStoreView(base, OverrideLayer())
    assert overlay.initialized is True
    base._initialized = False
    assert overlay.initialized is False


@pytest.mark.asyncio
async def test_async_overlay_get_and_all():
    base = FakeBaseStore(flags={'both': flag('both', 1), 'base-only': flag('base-only', 1)}, initialized=False)
    layer = OverrideLayer()
    layer.set_all({'both': flag('both', 99), 'override-only': flag('override-only', 1)}, {'seg': segment('seg')})
    overlay = AsyncOverrideStoreView(FakeAsyncBaseStore(base), layer)

    both = await overlay.get(FEATURES, 'both')
    assert both.version == 99 and both.is_override is True
    base_only = await overlay.get(FEATURES, 'base-only')
    assert base_only.is_override is False
    assert (await overlay.get(FEATURES, 'nowhere')) is None
    assert (await overlay.get(SEGMENTS, 'seg')).is_override is True

    items = await overlay.all(FEATURES)
    assert sorted(items.keys()) == ['base-only', 'both', 'override-only']
    assert items['both'].version == 99


@pytest.mark.asyncio
async def test_async_overlay_all_when_base_fails():
    base = FakeBaseStore()
    base.fail_all = True
    layer = OverrideLayer()
    overlay = AsyncOverrideStoreView(FakeAsyncBaseStore(base), layer)
    with pytest.raises(RuntimeError):
        await overlay.all(FEATURES)
    # The failure propagates whatever the layer holds.
    layer.set_all({'override-1': flag('override-1')}, {})
    with pytest.raises(RuntimeError):
        await overlay.all(FEATURES)
    assert (await overlay.get(FEATURES, 'override-1')).is_override is True


# ---------------------------------------------------------------------------
# Sink
# ---------------------------------------------------------------------------

class SinkFixture:
    def __init__(self, base: FakeBaseStore):
        self.base = base
        self.layer = OverrideLayer()
        self.notified: List[str] = []
        self.listening = True
        self.sink = OverrideSinkImpl(self.layer, base, lambda key: self.notified.append(key), lambda: self.listening)

    def take_notified(self) -> List[str]:
        result = sorted(self.notified)
        del self.notified[:]
        return result


def test_sink_notifies_on_add_change_remove():
    base = FakeBaseStore(flags={'flag1': flag('flag1', 1)})
    f = SinkFixture(base)

    # Adding an override is a change even though flag1 also exists in base data.
    f.sink.set_overrides({'flag1': flag('flag1', 1), 'flag2': flag('flag2', 1)}, {})
    assert f.take_notified() == ['flag1', 'flag2']

    # An identical replacement (rebuilt from scratch, new objects) changes nothing.
    f.sink.set_overrides({'flag1': flag('flag1', 1), 'flag2': flag('flag2', 1)}, {})
    assert f.take_notified() == []

    # Changing one entry notifies only that entry.
    f.sink.set_overrides({'flag1': flag('flag1', 1), 'flag2': flag('flag2', 2)}, {})
    assert f.take_notified() == ['flag2']

    # A change in content at the same version is a change.
    f.sink.set_overrides({'flag1': flag('flag1', 1), 'flag2': FlagBuilder('flag2').version(2).on(False).build()}, {})
    assert f.take_notified() == ['flag2']

    # Removing overrides notifies them: flag1 reverts to base data, flag2 to not-found.
    f.sink.set_overrides({}, {})
    assert f.take_notified() == ['flag1', 'flag2']


def test_sink_segment_override_fans_out_to_dependent_flags():
    dependent = FlagBuilder('dependent').version(1).on(True).variations(True, False).fallthrough_variation(1).rules(
        FlagRuleBuilder().id('r').variation(0).clauses(make_clause_matching_segment_key('segment1')).build()
    ).build()
    base = FakeBaseStore(
        flags={'dependent': dependent, 'unrelated': flag('unrelated')},
        segments={'segment1': segment('segment1', 1)},
    )
    f = SinkFixture(base)
    f.sink.set_overrides({}, {'segment1': segment('segment1', 99)})
    # The segment itself is not a flag, so only the dependent flag is notified.
    assert f.take_notified() == ['dependent']


def test_sink_prerequisite_override_fans_out_through_the_chain():
    top = FlagBuilder('top').version(1).on(True).variations(True, False).fallthrough_variation(0).prerequisite('mid', 0).build()
    mid = FlagBuilder('mid').version(1).on(True).variations(True, False).fallthrough_variation(0).prerequisite('leaf', 0).build()
    base = FakeBaseStore(flags={'top': top, 'mid': mid, 'leaf': flag('leaf'), 'other': flag('other')})
    f = SinkFixture(base)
    f.sink.set_overrides({'leaf': flag('leaf', 5)}, {})
    assert f.take_notified() == ['leaf', 'mid', 'top']


def test_sink_removing_a_segment_override_notifies_flags_that_reference_it():
    # The override of "dependent" references segment "s". Removing the override of "s" alone
    # changes what "dependent" evaluates to, so "dependent" is notified through the dependency
    # fan-out even though its own override did not change.
    dependent_override = FlagBuilder('dependent').version(2).on(True).variations(True, False).fallthrough_variation(1).rules(
        FlagRuleBuilder().variation(0).clauses(make_clause_matching_segment_key('s')).build()
    ).build()
    base = FakeBaseStore(flags={'dependent': flag('dependent')}, segments={'s': segment('s')})
    f = SinkFixture(base)
    f.sink.set_overrides({'dependent': dependent_override}, {'s': segment('s', 2)})
    f.take_notified()
    f.sink.set_overrides({'dependent': dependent_override}, {})
    assert f.take_notified() == ['dependent']


def test_sink_skips_change_computation_when_nothing_listens():
    base = FakeBaseStore(flags={'flag1': flag('flag1')})
    f = SinkFixture(base)
    f.listening = False
    f.sink.set_overrides({'flag1': flag('flag1', 2)}, {})
    assert f.take_notified() == []
    assert f.layer.get(FEATURES, 'flag1').version == 2


def test_sink_close_keeps_the_layer_and_ignores_later_snapshots():
    f = SinkFixture(FakeBaseStore())
    f.sink.set_overrides({'flag1': flag('flag1')}, {})
    assert f.take_notified() == ['flag1']

    f.sink.close()
    assert f.layer.get(FEATURES, 'flag1') is not None
    assert f.take_notified() == []

    # A snapshot after closing changes nothing.
    f.sink.set_overrides({'flag2': flag('flag2')}, {})
    assert f.layer.get(FEATURES, 'flag1') is not None
    assert f.layer.get(FEATURES, 'flag2') is None
    assert f.take_notified() == []


def test_sink_close_and_clear_clears_the_layer_and_ignores_later_snapshots():
    f = SinkFixture(FakeBaseStore())
    f.sink.set_overrides({'flag1': flag('flag1')}, {})
    assert f.take_notified() == ['flag1']

    # Clearing removes what the source supplied, and the removal is a change.
    f.sink.close_and_clear()
    assert f.layer.is_empty is True
    assert f.take_notified() == ['flag1']

    # A snapshot after closing changes nothing.
    f.sink.set_overrides({'flag1': flag('flag1')}, {})
    assert f.layer.is_empty is True
    assert f.take_notified() == []


def test_sink_listener_can_close_the_sink():
    # A listener that closes the client closes the sink. The sink must not hold its lock while
    # it notifies, or the close waits forever.
    f = SinkFixture(FakeBaseStore())
    f.sink.set_overrides({'flag1': flag('flag1')}, {})
    f.take_notified()

    def notify(key: str):
        f.notified.append(key)
        f.sink.close()

    f.sink._notify = notify
    worker = threading.Thread(target=lambda: f.sink.set_overrides({'flag1': flag('flag1', 2)}, {}), daemon=True)
    worker.start()
    worker.join(5)

    assert not worker.is_alive(), "Closing the sink from a listener did not return"
    assert f.take_notified() == ['flag1']
    f.sink.set_overrides({'flag2': flag('flag2')}, {})
    assert f.take_notified() == []


def test_sink_close_does_not_wait_for_a_snapshot_in_progress():
    # A listener can close the client on a thread that holds the store lock. A snapshot in
    # progress on another thread can wait for that lock while it reads the base store. Close
    # must not wait for the snapshot, or the two threads wait for each other.
    class BlockingBaseStore(FakeBaseStore):
        def __init__(self):
            super().__init__(flags={'flag1': flag('flag1')})
            self.reading = threading.Event()
            self.release = threading.Event()

        def all(self, kind, callback=lambda x: x):
            self.reading.set()
            self.release.wait(5)
            return super().all(kind, callback)

    base = BlockingBaseStore()
    f = SinkFixture(base)
    snapshot = threading.Thread(target=lambda: f.sink.set_overrides({'flag1': flag('flag1', 2)}, {}), daemon=True)
    snapshot.start()
    assert base.reading.wait(5), "The snapshot did not read the base store"

    closer = threading.Thread(target=f.sink.close, daemon=True)
    closer.start()
    closer.join(1)
    closed_while_reading = not closer.is_alive()

    base.release.set()
    snapshot.join(5)
    closer.join(5)
    assert closed_while_reading, "Close waited for the snapshot in progress"

    # The snapshot in progress completes. A later snapshot is ignored.
    assert f.layer.get(FEATURES, 'flag1').version == 2
    f.take_notified()
    f.sink.set_overrides({'flag2': flag('flag2')}, {})
    assert f.layer.get(FEATURES, 'flag2') is None
    assert f.take_notified() == []


def test_sink_notifies_directly_changed_keys_when_base_read_fails():
    base = FakeBaseStore(flags={'flag1': flag('flag1')})
    base.fail_all = True
    f = SinkFixture(base)
    f.sink.set_overrides({'flag1': flag('flag1', 2)}, {})
    assert f.take_notified() == ['flag1']


def test_sink_invalid_snapshot_raises_and_changes_nothing():
    base = FakeBaseStore()
    f = SinkFixture(base)
    f.sink.set_overrides({'flag1': flag('flag1')}, {})
    f.take_notified()
    with pytest.raises(ValueError):
        f.sink.set_overrides({'flag1': {'key': 'flag1', 'version': 'bad'}}, {})
    assert f.layer.get(FEATURES, 'flag1').version == 1
    assert f.take_notified() == []


@pytest.mark.parametrize('listening', [True, False], ids=['listening', 'not-listening'])
@pytest.mark.parametrize('as_model', [False, True], ids=['dict', 'model'])
@pytest.mark.parametrize('kind', [FEATURES, SEGMENTS], ids=['flag', 'segment'])
def test_sink_rejects_a_snapshot_that_holds_a_deleted_item_logs_it_and_notifies_nothing(kind, as_model, listening, caplog):
    dependent = FlagBuilder('dependent').version(1).on(True).variations(True, False).fallthrough_variation(1).rules(
        FlagRuleBuilder().variation(0).clauses(make_clause_matching_segment_key('segment1')).build()
    ).build()
    f = SinkFixture(FakeBaseStore(flags={'dependent': dependent}))
    f.sink.set_overrides({'flag1': flag('flag1')}, {'segment1': segment('segment1')})
    f.take_notified()
    f.listening = listening
    caplog.clear()
    flags, segments = snapshot_with_deleted_item(kind, as_model)

    with pytest.raises(ValueError) as e:
        f.sink.set_overrides(flags, segments)

    assert str(e.value) == deleted_item_message(kind)
    assert f.layer.get(FEATURES, 'flag1').version == 1
    assert f.layer.get(SEGMENTS, 'segment1').version == 1
    assert f.layer.get(kind, 'deleted-key') is None
    assert f.take_notified() == []
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert errors == ['Rejected an override snapshot; the overrides in effect stay: ' + deleted_item_message(kind)]

    # The sink still accepts the next snapshot.
    f.listening = True
    f.sink.set_overrides({'flag1': flag('flag1', 3)}, {})
    assert f.layer.get(FEATURES, 'flag1').version == 3
    assert f.take_notified() == ['dependent', 'flag1']
