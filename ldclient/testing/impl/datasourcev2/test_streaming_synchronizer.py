# pylint: disable=missing-docstring, too-few-public-methods


import json
from abc import abstractmethod
from typing import Iterable, List, Optional
from unittest import mock

import pytest
from ld_eventsource.actions import Action, Start
from ld_eventsource.http import HTTPStatusError
from ld_eventsource.sse_client import Event, Fault

from ldclient.config import Config, DataSourceBuilderConfig, HTTPConfig
from ldclient.impl import retry
from ldclient.impl.datasourcev2.streaming import (
    STREAMING_ENDPOINT,
    SseClientBuilder,
    StreamingDataSource
)
from ldclient.impl.datasystem.protocolv2 import (
    DeleteObject,
    Error,
    EventName,
    Goodbye,
    PutObject
)
from ldclient.impl.events.diagnostics import _DiagnosticAccumulator
from ldclient.impl.retry import STREAMING_RESET_INTERVAL
from ldclient.impl.util import (
    _LD_ENVID_HEADER,
    _LD_FD_FALLBACK_HEADER,
    _LD_FD_FALLBACK_TTL_HEADER
)
from ldclient.interfaces import (
    ChangeType,
    DataSourceErrorKind,
    DataSourceState,
    IntentCode,
    ObjectKind,
    Payload,
    Selector,
    SelectorStore,
    ServerIntent
)
from ldclient.testing.mock_components import MockSelectorStore


def list_sse_client(
    events: Iterable[Action],  # pylint: disable=redefined-outer-name
) -> SseClientBuilder:
    def builder(
        base_uri: str,  # pylint: disable=unused-argument
        http_options: HTTPConfig,  # pylint: disable=unused-argument
        initial_reconnect_delay: float,
        config: DataSourceBuilderConfig,  # pylint: disable=unused-argument
        ss: SelectorStore  # pylint: disable=unused-argument
    ):
        return ListBasedSseClient(events)

    return builder


def make_streaming_data_source() -> StreamingDataSource:
    """Helper to create a StreamingDataSource with the new constructor signature."""
    config = Config("key")
    return StreamingDataSource(
        config.stream_base_uri + STREAMING_ENDPOINT,
        config.http,
        config.initial_reconnect_delay,
        config
    )


class ListBasedSseClient:
    def __init__(
        self, events: Optional[Iterable[Action]] = None
    ):  # pylint: disable=redefined-outer-name
        self._events = [] if events is None else events

    @property
    def all(self) -> Iterable[Action]:
        return self._events

    @property
    def next_retry_delay(self):
        return 1

    def interrupt(self):
        pass

    def close(self):
        pass


class HttpExceptionThrowingSseClient:
    def __init__(self, status_codes: List[int]):  # pylint: disable=redefined-outer-name
        self._status_codes = status_codes
        self._index = 0

    @property
    @abstractmethod
    def all(self) -> Iterable[Action]:
        if self._index >= len(self._status_codes):
            raise IndexError("Invalid number of status codes provided")

        code = self._status_codes[self._index % len(self._status_codes)]
        self._index += 1

        raise HTTPStatusError(code)


def test_ignores_unknown_events():
    class UnknownTypeOfEvent(Action):
        pass

    unknown_named_event = Event(event="Unknown")
    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = list_sse_client([UnknownTypeOfEvent(), unknown_named_event])

    assert len(list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))) == 0


def test_ignores_faults_without_errors():
    errorless_fault = Fault(error=None)
    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = list_sse_client([errorless_fault])

    assert len(list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))) == 0


@pytest.fixture
def events() -> dict:
    server_intent = ServerIntent(
        payload=Payload(
            id="id",
            target=300,
            code=IntentCode.TRANSFER_FULL,
            reason="cant-catchup",
        )
    )
    intent_event = Event(
        event=EventName.SERVER_INTENT,
        data=json.dumps(server_intent.to_dict()),
    )

    put = PutObject(
        version=100, kind=ObjectKind.FLAG, key="flag-key", object={"key": "flag-key"}
    )
    put_event = Event(
        event=EventName.PUT_OBJECT,
        data=json.dumps(put.to_dict()),
    )
    delete = DeleteObject(version=101, kind=ObjectKind.FLAG, key="flag-key")
    delete_event = Event(
        event=EventName.DELETE_OBJECT,
        data=json.dumps(delete.to_dict()),
    )

    selector = Selector(state="p:SOMETHING:300", version=300)
    payload_transferred_event = Event(
        event=EventName.PAYLOAD_TRANSFERRED,
        data=json.dumps(selector.to_dict()),
    )

    goodbye = Goodbye(reason="test reason")
    goodbye_event = Event(
        event=EventName.GOODBYE,
        data=json.dumps(goodbye.to_dict()),
    )

    error = Error(payload_id="p:SOMETHING:300", reason="test reason")
    error_event = Event(
        event=EventName.ERROR,
        data=json.dumps(error.to_dict()),
    )

    heartbeat_event = Event(event=EventName.HEARTBEAT)

    return {
        EventName.SERVER_INTENT: intent_event,
        EventName.PAYLOAD_TRANSFERRED: payload_transferred_event,
        EventName.PUT_OBJECT: put_event,
        EventName.DELETE_OBJECT: delete_event,
        EventName.GOODBYE: goodbye_event,
        EventName.ERROR: error_event,
        EventName.HEARTBEAT: heartbeat_event,
    }


def test_handles_no_changes():
    server_intent = ServerIntent(
        payload=Payload(
            id="id",
            target=300,
            code=IntentCode.TRANSFER_NONE,
            reason="up-to-date",
        )
    )
    intent_event = Event(
        event=EventName.SERVER_INTENT,
        data=json.dumps(server_intent.to_dict()),
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = list_sse_client([intent_event])
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].error is None
    assert updates[0].fallback_to_fdv1 is False
    assert updates[0].environment_id is None
    assert updates[0].change_set is None


def test_handles_empty_changeset(events):  # pylint: disable=redefined-outer-name
    builder = list_sse_client(
        [
            events[EventName.SERVER_INTENT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].error is None
    assert updates[0].fallback_to_fdv1 is False
    assert updates[0].environment_id is None

    assert updates[0].change_set is not None
    assert len(updates[0].change_set.changes) == 0
    assert updates[0].change_set.selector.is_defined()
    assert updates[0].change_set.selector.version == 300
    assert updates[0].change_set.selector.state == "p:SOMETHING:300"
    assert updates[0].change_set.intent_code == IntentCode.TRANSFER_FULL


def test_handles_put_objects(events):  # pylint: disable=redefined-outer-name
    builder = list_sse_client(
        [
            events[EventName.SERVER_INTENT],
            events[EventName.PUT_OBJECT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].error is None
    assert updates[0].fallback_to_fdv1 is False
    assert updates[0].environment_id is None

    assert updates[0].change_set is not None
    assert len(updates[0].change_set.changes) == 1
    assert updates[0].change_set.changes[0].action == ChangeType.PUT
    assert updates[0].change_set.changes[0].kind == ObjectKind.FLAG
    assert updates[0].change_set.changes[0].key == "flag-key"
    assert updates[0].change_set.changes[0].object == {"key": "flag-key"}
    assert updates[0].change_set.changes[0].version == 100
    assert updates[0].change_set.selector.is_defined()
    assert updates[0].change_set.selector.version == 300
    assert updates[0].change_set.selector.state == "p:SOMETHING:300"
    assert updates[0].change_set.intent_code == IntentCode.TRANSFER_FULL


def test_handles_delete_objects(events):  # pylint: disable=redefined-outer-name
    builder = list_sse_client(
        [
            events[EventName.SERVER_INTENT],
            events[EventName.DELETE_OBJECT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].error is None
    assert updates[0].fallback_to_fdv1 is False
    assert updates[0].environment_id is None

    assert updates[0].change_set is not None
    assert len(updates[0].change_set.changes) == 1
    assert updates[0].change_set.changes[0].action == ChangeType.DELETE
    assert updates[0].change_set.changes[0].kind == ObjectKind.FLAG
    assert updates[0].change_set.changes[0].key == "flag-key"
    assert updates[0].change_set.changes[0].version == 101
    assert updates[0].change_set.selector.is_defined()
    assert updates[0].change_set.selector.version == 300
    assert updates[0].change_set.selector.state == "p:SOMETHING:300"
    assert updates[0].change_set.intent_code == IntentCode.TRANSFER_FULL


def test_ignores_objects_with_unknown_kinds(events):  # pylint: disable=redefined-outer-name
    unknown_put_event = Event(
        event=EventName.PUT_OBJECT,
        data=json.dumps({"version": 1, "kind": "some-future-kind", "key": "unknown-key", "object": {"foo": 1}}),
    )
    unknown_delete_event = Event(
        event=EventName.DELETE_OBJECT,
        data=json.dumps({"version": 2, "kind": "some-future-kind", "key": "unknown-key"}),
    )
    builder = list_sse_client(
        [
            events[EventName.SERVER_INTENT],
            unknown_put_event,
            events[EventName.PUT_OBJECT],
            unknown_delete_event,
            events[EventName.DELETE_OBJECT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    # Stream a payload that mixes unknown kinds with known flag changes.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The payload completes with only the known changes and no error.
    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].error is None

    assert updates[0].change_set is not None
    assert [(c.action, c.kind, c.key) for c in updates[0].change_set.changes] == [
        (ChangeType.PUT, ObjectKind.FLAG, "flag-key"),
        (ChangeType.DELETE, ObjectKind.FLAG, "flag-key"),
    ]
    assert updates[0].change_set.selector.state == "p:SOMETHING:300"


@pytest.mark.parametrize("event_name", [EventName.PUT_OBJECT, EventName.DELETE_OBJECT])
@pytest.mark.parametrize(
    "data, problem",
    [
        ('"x"', "data must be an object"),
        ("[1]", "data must be an object"),
        ("null", "data must be an object"),
        ("5", "data must be an object"),
        ('{"version": 1, "key": "flag-key", "object": {}}', "kind must be a string"),
        ('{"version": 1, "kind": null, "key": "flag-key", "object": {}}', "kind must be a string"),
        ('{"version": 1, "kind": 5, "key": "flag-key", "object": {}}', "kind must be a string"),
        ('{"version": 1, "kind": ["flag"], "key": "flag-key", "object": {}}', "kind must be a string"),
    ],
)
def test_rejects_malformed_objects(events, event_name, data, problem):  # pylint: disable=redefined-outer-name
    builder = list_sse_client(
        [
            events[EventName.SERVER_INTENT],
            Event(event=event_name, data=data),
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].change_set is None
    assert updates[0].error is not None
    assert updates[0].error.kind == DataSourceErrorKind.UNKNOWN
    assert updates[0].error.message == f"{event_name.value} {problem}"


def test_swallows_goodbye(events):  # pylint: disable=redefined-outer-name
    builder = list_sse_client(
        [
            events[EventName.SERVER_INTENT],
            events[EventName.GOODBYE],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].error is None
    assert updates[0].fallback_to_fdv1 is False
    assert updates[0].environment_id is None

    assert updates[0].change_set is not None
    assert len(updates[0].change_set.changes) == 0
    assert updates[0].change_set.selector.is_defined()
    assert updates[0].change_set.selector.version == 300
    assert updates[0].change_set.selector.state == "p:SOMETHING:300"
    assert updates[0].change_set.intent_code == IntentCode.TRANSFER_FULL


@pytest.mark.parametrize("ttl, expected_ttl", [
    (60, 60),
    (1.5, 1.5),
    ("soon", None),
])
def test_goodbye_with_fallback_ttl_halts_with_directive(events, ttl, expected_ttl):
    goodbye_event = Event(
        event=EventName.GOODBYE,
        data=json.dumps({"reason": "test reason", "protocolFallbackTTL": ttl}),
    )
    builder = list_sse_client(
        [
            events[EventName.SERVER_INTENT],
            goodbye_event,
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    diagnostic_accumulator = _DiagnosticAccumulator(1)
    synchronizer.set_diagnostic_accumulator(diagnostic_accumulator)

    # Run the synchronizer until the goodbye stops it.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The payload after the goodbye produces no update.
    assert len(updates) == 1

    # The goodbye's update is interrupted and carries the directive and its TTL.
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].fallback_to_fdv1 is True
    assert updates[0].fallback_ttl == expected_ttl

    # The goodbye does not count as a successful stream init.
    assert diagnostic_accumulator.create_event_and_reset(0, 0)['streamInits'] == []


def test_swallows_heartbeat(events):  # pylint: disable=redefined-outer-name
    builder = list_sse_client(
        [
            events[EventName.SERVER_INTENT],
            events[EventName.HEARTBEAT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].error is None
    assert updates[0].fallback_to_fdv1 is False
    assert updates[0].environment_id is None

    assert updates[0].change_set is not None
    assert len(updates[0].change_set.changes) == 0
    assert updates[0].change_set.selector.is_defined()
    assert updates[0].change_set.selector.version == 300
    assert updates[0].change_set.selector.state == "p:SOMETHING:300"
    assert updates[0].change_set.intent_code == IntentCode.TRANSFER_FULL


def test_error_resets(events):  # pylint: disable=redefined-outer-name
    builder = list_sse_client(
        [
            events[EventName.SERVER_INTENT],
            events[EventName.PUT_OBJECT],
            events[EventName.ERROR],
            events[EventName.DELETE_OBJECT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].error is None
    assert updates[0].fallback_to_fdv1 is False
    assert updates[0].environment_id is None

    assert updates[0].change_set is not None
    assert len(updates[0].change_set.changes) == 1
    assert updates[0].change_set.intent_code == IntentCode.TRANSFER_FULL
    assert updates[0].change_set.changes[0].action == ChangeType.DELETE


def test_handles_out_of_order(events):  # pylint: disable=redefined-outer-name
    builder = list_sse_client(
        [
            events[EventName.PUT_OBJECT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].change_set is None
    assert updates[0].fallback_to_fdv1 is False
    assert updates[0].environment_id is None

    assert updates[0].error is not None
    assert updates[0].error.kind == DataSourceErrorKind.UNKNOWN
    assert updates[0].error.status_code == 0


def test_invalid_json_decoding(events):  # pylint: disable=redefined-outer-name
    intent_event = Event(
        event=EventName.SERVER_INTENT,
        data="{invalid_json",
    )
    builder = list_sse_client(
        [
            # This will generate an error but the stream should continue
            intent_event,
            # We send these valid combinations to ensure we get the stream back
            # on track.
            events[EventName.SERVER_INTENT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 2
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].change_set is None
    assert updates[0].fallback_to_fdv1 is False
    assert updates[0].environment_id is None

    assert updates[0].error is not None
    assert updates[0].error.kind == DataSourceErrorKind.INVALID_DATA
    assert updates[0].error.status_code == 0

    assert updates[1].state == DataSourceState.VALID
    assert updates[1].change_set is not None
    assert len(updates[1].change_set.changes) == 0


def test_stops_and_reports_unexpected_failure_on_unexpected_status_code(
    events,
):  # pylint: disable=redefined-outer-name
    error = HTTPStatusError(401)
    fault = Fault(error=error)
    builder = list_sse_client(
        [
            fault,
            # We send these valid combinations to ensure the stream is NOT
            # being processed after the 401.
            events[EventName.SERVER_INTENT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder

    # Run the synchronizer until it stops.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # It stops after one update that reports an unexpected failure.
    assert len(updates) == 1
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].unexpected_failure is True
    assert updates[0].change_set is None
    assert updates[0].fallback_to_fdv1 is False
    assert updates[0].environment_id is None

    assert updates[0].error is not None
    assert updates[0].error.kind == DataSourceErrorKind.ERROR_RESPONSE
    assert updates[0].error.status_code == 401


def test_continues_on_recoverable_status_code(
    events,
):  # pylint: disable=redefined-outer-name
    error1 = HTTPStatusError(400)
    fault1 = Fault(error=error1)

    error2 = HTTPStatusError(408)
    fault2 = Fault(error=error2)

    builder = list_sse_client(
        [
            # A 400, which is a normal error.
            fault1,
            events[EventName.SERVER_INTENT],
            # A 408, which is a normal error.
            fault2,
            # A complete payload after the errors.
            events[EventName.SERVER_INTENT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )
    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder

    # Run the synchronizer through the events.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The 400 is reported as a normal failure.
    assert len(updates) == 3
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].unexpected_failure is False
    assert updates[0].error is not None
    assert updates[0].error.kind == DataSourceErrorKind.ERROR_RESPONSE
    assert updates[0].error.status_code == 400

    # The 408 is reported as a normal failure.
    assert updates[1].state == DataSourceState.INTERRUPTED
    assert updates[1].unexpected_failure is False
    assert updates[1].error is not None
    assert updates[1].error.kind == DataSourceErrorKind.ERROR_RESPONSE
    assert updates[1].error.status_code == 408

    # The stream continues and delivers the payload.
    assert updates[2].state == DataSourceState.VALID
    assert updates[2].change_set is not None
    assert len(updates[2].change_set.changes) == 0
    assert updates[2].change_set.selector.version == 300
    assert updates[2].change_set.selector.state == "p:SOMETHING:300"
    assert updates[2].change_set.intent_code == IntentCode.TRANSFER_FULL


def test_envid_from_start_action(events):  # pylint: disable=redefined-outer-name
    """Test that environment ID is captured from Start action headers"""
    start_action = Start(headers={_LD_ENVID_HEADER: 'test-env-123'})

    builder = list_sse_client(
        [
            start_action,
            events[EventName.SERVER_INTENT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].environment_id == 'test-env-123'


def test_envid_not_cleared_from_next_start(events):  # pylint: disable=redefined-outer-name
    """Test that environment ID is captured from Start action headers"""
    start_action_with_headers = Start(headers={_LD_ENVID_HEADER: 'test-env-123'})
    start_action_without_headers = Start()

    builder = list_sse_client(
        [
            start_action_with_headers,
            events[EventName.SERVER_INTENT],
            events[EventName.PAYLOAD_TRANSFERRED],
            start_action_without_headers,
            events[EventName.SERVER_INTENT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 2
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].environment_id == 'test-env-123'

    assert updates[1].state == DataSourceState.VALID
    assert updates[1].environment_id == 'test-env-123'


def test_envid_preserved_across_events(events):  # pylint: disable=redefined-outer-name
    """Test that environment ID is preserved across multiple events after being set on Start"""
    start_action = Start(headers={_LD_ENVID_HEADER: 'test-env-456'})

    builder = list_sse_client(
        [
            start_action,
            events[EventName.SERVER_INTENT],
            events[EventName.PUT_OBJECT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].environment_id == 'test-env-456'
    assert updates[0].change_set is not None
    assert len(updates[0].change_set.changes) == 1


def test_fallback_header_with_no_payload_emits_no_update():
    """A Start carrying X-LD-FD-Fallback with no following payload events
    must not synthesize an Update. The directive only fires once a payload
    has been applied or an error has been observed."""
    start_action = Start(headers={_LD_ENVID_HEADER: 'test-env-fallback', _LD_FD_FALLBACK_HEADER: 'true'})

    builder = list_sse_client([start_action])

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert updates == []


def test_fallback_header_with_payload_emits_valid_with_fallback(events):  # pylint: disable=redefined-outer-name
    """When the response carries X-LD-FD-Fallback: true and a valid SSE
    payload, the synchronizer must apply the payload and then emit a single
    Valid update with fallback_to_fdv1=True so the consumer can hand off to
    the FDv1 Fallback Synchronizer."""
    start_action = Start(headers={
        _LD_ENVID_HEADER: 'test-env-fallback',
        _LD_FD_FALLBACK_HEADER: 'true',
        _LD_FD_FALLBACK_TTL_HEADER: '30',
    })

    builder = list_sse_client(
        [
            start_action,
            events[EventName.SERVER_INTENT],
            events[EventName.PUT_OBJECT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].fallback_to_fdv1 is True
    assert updates[0].fallback_ttl == 30
    assert updates[0].environment_id == 'test-env-fallback'
    assert updates[0].change_set is not None
    assert len(updates[0].change_set.changes) == 1


def test_fallback_latched_on_start_carries_through_unrecoverable_fault():
    """Once a Start latches the FDv1 directive, a Fault with an unexpected
    status that follows must propagate the directive even when the error
    itself does not carry the header. The latched state from the original
    Start drives the Update emitted on shutdown -- losing it would silently
    strand the consumer on FDv2 instead of handing off to the FDv1 Fallback
    Synchronizer."""
    start_action = Start(headers={_LD_FD_FALLBACK_HEADER: 'true'})
    # 401 is unexpected, and the error carries no fallback header itself.
    error = HTTPStatusError(401)
    fault_action = Fault(error=error)

    builder = list_sse_client([start_action, fault_action])

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder

    # Run the synchronizer until the 401 stops it.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The one update reports the unexpected failure and carries the latched directive.
    assert len(updates) == 1
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].unexpected_failure is True
    assert updates[0].fallback_to_fdv1 is True
    assert updates[0].error is not None
    assert updates[0].error.status_code == 401


def test_fallback_latched_on_start_carries_through_recoverable_fault():
    """A recoverable Fault arriving after the directive was latched must also
    propagate the signal and halt the stream -- the directive overrides the
    ordinary retry policy."""
    start_action = Start(headers={_LD_FD_FALLBACK_HEADER: 'true'})
    # 408 is recoverable; without the latch we would retry transparently.
    fault_action = Fault(error=HTTPStatusError(408))

    builder = list_sse_client([start_action, fault_action])

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].fallback_to_fdv1 is True
    # 408 is recoverable so the Update from _handle_error is INTERRUPTED, but
    # the latched directive must still drive the consumer to FDv1.
    assert updates[0].state == DataSourceState.INTERRUPTED


def test_fallback_latched_on_start_carries_through_malformed_event(events):  # pylint: disable=redefined-outer-name
    """A malformed event (JSONDecodeError) after the directive was latched
    must propagate the signal on the resulting Interrupted Update."""
    bad_event = Event(event=EventName.PUT_OBJECT, data="not valid json")
    start_action = Start(headers={_LD_FD_FALLBACK_HEADER: 'true'})

    builder = list_sse_client([start_action, events[EventName.SERVER_INTENT], bad_event])

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The malformed-event update must surface the latched directive so the
    # consumer can hand off to FDv1 instead of trying to keep the FDv2 stream.
    assert len(updates) == 1
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].fallback_to_fdv1 is True
    assert updates[0].error is not None
    assert updates[0].error.kind == DataSourceErrorKind.INVALID_DATA


def test_envid_from_fault_action():
    """Test that environment ID is captured from Fault action headers"""
    error = HTTPStatusError(401, headers={_LD_ENVID_HEADER: 'test-env-fault'})
    fault_action = Fault(error=error)

    builder = list_sse_client([fault_action])

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder

    # Run the synchronizer until the 401 stops it.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The update carries the environment ID from the fault's headers.
    assert len(updates) == 1
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].environment_id == 'test-env-fault'
    assert updates[0].error is not None
    assert updates[0].error.status_code == 401


def test_envid_not_cleared_from_next_error():
    """Test that environment ID is captured from Fault action headers"""
    error_with_headers_ = HTTPStatusError(408, headers={_LD_ENVID_HEADER: 'test-env-fault'})
    error_without_headers_ = HTTPStatusError(401)
    fault_action_with_headers = Fault(error=error_with_headers_)
    fault_action_without_headers = Fault(error=error_without_headers_)

    builder = list_sse_client([fault_action_with_headers, fault_action_without_headers])

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder

    # Run the synchronizer through a 408 with headers and a 401 without them.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The 408 update carries the environment ID from its headers.
    assert len(updates) == 2
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].environment_id == 'test-env-fault'
    assert updates[0].error is not None
    assert updates[0].error.status_code == 408

    # The 401 update keeps the environment ID from the earlier fault.
    assert updates[1].state == DataSourceState.INTERRUPTED
    assert updates[1].environment_id == 'test-env-fault'
    assert updates[1].error is not None
    assert updates[1].error.status_code == 401


def test_envid_from_fault_with_fallback():
    """Test that environment ID and fallback are captured from Fault action"""
    error = HTTPStatusError(503, headers={
        _LD_ENVID_HEADER: 'test-env-503',
        _LD_FD_FALLBACK_HEADER: 'true',
        _LD_FD_FALLBACK_TTL_HEADER: '30',
    })
    fault_action = Fault(error=error)

    builder = list_sse_client([fault_action])

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder

    # Run the synchronizer until the directive stops it.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The update carries the directive and the environment ID, and a 503 is not unexpected.
    assert len(updates) == 1
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].unexpected_failure is False
    assert updates[0].fallback_to_fdv1 is True
    assert updates[0].fallback_ttl == 30
    assert updates[0].environment_id == 'test-env-503'


def test_unexpected_status_code_with_fallback_header_reports_both():
    error = HTTPStatusError(401, headers={_LD_FD_FALLBACK_HEADER: 'true'})

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = list_sse_client([Fault(error=error)])

    # Run the synchronizer until it stops.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # One update reports both the unexpected failure and the directive.
    assert len(updates) == 1
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].unexpected_failure is True
    assert updates[0].fallback_to_fdv1 is True


def test_envid_from_recoverable_fault(events):  # pylint: disable=redefined-outer-name
    """Test that environment ID is captured from recoverable Fault and preserved in subsequent events"""
    error = HTTPStatusError(400, headers={_LD_ENVID_HEADER: 'test-env-400'})
    fault_action = Fault(error=error)

    builder = list_sse_client(
        [
            fault_action,
            events[EventName.SERVER_INTENT],
            events[EventName.PAYLOAD_TRANSFERRED],
        ]
    )

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 2
    # First update from the fault
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].environment_id == 'test-env-400'

    # Second update should preserve the envid
    assert updates[1].state == DataSourceState.VALID
    assert updates[1].environment_id == 'test-env-400'


def test_envid_missing_when_no_headers():
    """Test that environment ID is None when no headers are present"""
    start_action = Start()

    server_intent = ServerIntent(
        payload=Payload(
            id="id",
            target=300,
            code=IntentCode.TRANSFER_NONE,
            reason="up-to-date",
        )
    )
    intent_event = Event(
        event=EventName.SERVER_INTENT,
        data=json.dumps(server_intent.to_dict()),
    )

    builder = list_sse_client([start_action, intent_event])

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = builder
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert len(updates) == 1
    assert updates[0].state == DataSourceState.VALID
    assert updates[0].environment_id is None


class _FrozenClock:
    """Stands in for the ``time`` module that the retry module reads."""

    def __init__(self):
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now


@pytest.fixture
def clock():
    frozen = _FrozenClock()
    with mock.patch.object(retry, 'time', frozen):
        yield frozen


def test_reports_reset_threshold_once_on_a_message_after_the_reset_interval(events, clock):  # pylint: disable=redefined-outer-name
    def actions():
        # A payload starts healthy operation.
        yield events[EventName.SERVER_INTENT]
        yield events[EventName.PAYLOAD_TRANSFERRED]
        # Two heartbeats arrive after the stream has been healthy for the reset interval.
        clock.now += STREAMING_RESET_INTERVAL
        yield events[EventName.HEARTBEAT]
        yield events[EventName.HEARTBEAT]

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = list_sse_client(actions())

    # Run the synchronizer through the actions.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The payload update does not meet the threshold.
    assert len(updates) == 2
    assert updates[0].reset_threshold_met is False

    # The first heartbeat reports the threshold on a valid update with no data.
    assert updates[1].state == DataSourceState.VALID
    assert updates[1].reset_threshold_met is True
    assert updates[1].change_set is None


def test_reports_reset_threshold_before_a_failure_after_the_reset_interval(events, clock):  # pylint: disable=redefined-outer-name
    def actions():
        # A payload starts healthy operation.
        yield events[EventName.SERVER_INTENT]
        yield events[EventName.PAYLOAD_TRANSFERRED]
        # A normal error arrives after the stream has been healthy for the reset interval.
        clock.now += STREAMING_RESET_INTERVAL
        yield Fault(error=HTTPStatusError(500))

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = list_sse_client(actions())

    # Run the synchronizer through the actions.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The threshold that was met before the failure is reported first.
    assert len(updates) == 3
    assert updates[1].state == DataSourceState.VALID
    assert updates[1].reset_threshold_met is True

    # The failure is reported after it.
    assert updates[2].state == DataSourceState.INTERRUPTED


@pytest.mark.parametrize("fault", [Fault(error=HTTPStatusError(500)), Fault(error=None)])
def test_a_stream_failure_restarts_the_reset_measurement(events, clock, fault):  # pylint: disable=redefined-outer-name
    def actions():
        # A payload starts healthy operation.
        yield events[EventName.SERVER_INTENT]
        yield events[EventName.PAYLOAD_TRANSFERRED]
        # The stream fails just before the reset interval.
        clock.now += STREAMING_RESET_INTERVAL - 1
        yield fault
        # A new payload starts healthy operation again.
        yield events[EventName.SERVER_INTENT]
        yield events[EventName.PAYLOAD_TRANSFERRED]
        # A heartbeat arrives just before the reset interval of the new stretch.
        clock.now += STREAMING_RESET_INTERVAL - 1
        yield events[EventName.HEARTBEAT]

    synchronizer = make_streaming_data_source()
    synchronizer._sse_client_builder = list_sse_client(actions())

    # Run the synchronizer through the actions.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # No update reports the threshold, because no healthy stretch lasted the interval.
    assert not any(u.reset_threshold_met for u in updates)
