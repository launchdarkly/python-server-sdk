import json
from typing import Iterator, Optional

import pytest
from ld_eventsource.sse_client import Event

from ldclient.impl.datasourcev2.polling import PollingDataSource, PollingResult
from ldclient.impl.datasourcev2.polling_common import PollingResponse
from ldclient.impl.datasystem.protocolv2 import (
    DeleteObject,
    Error,
    EventName,
    Goodbye,
    PutObject
)
from ldclient.impl.util import (
    _LD_ENVID_HEADER,
    _LD_FD_FALLBACK_HEADER,
    _LD_FD_FALLBACK_TTL_HEADER,
    UnsuccessfulResponseException,
    _Fail,
    _Success
)
from ldclient.interfaces import (
    ChangeSetBuilder,
    ChangeType,
    DataSourceErrorKind,
    DataSourceState,
    IntentCode,
    ObjectKind,
    Payload,
    Selector,
    ServerIntent
)
from ldclient.testing.mock_components import MockSelectorStore


class ListBasedRequester:
    def __init__(self, results: Iterator[PollingResult]):
        self._results = results
        self._index = 0

    def fetch(
        self, selector: Optional[Selector]
    ) -> PollingResult:  # pylint: disable=unused-argument
        return next(self._results)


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
    change_set = ChangeSetBuilder.no_changes()
    headers = {}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers))

    synchronizer = PollingDataSource(
        poll_interval=0.01, requester=ListBasedRequester(results=iter([polling_result]))
    )

    valid = next(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert valid.state == DataSourceState.VALID
    assert valid.error is None
    assert valid.fallback_to_fdv1 is False
    assert valid.environment_id is None
    assert valid.change_set is not None
    assert valid.change_set.intent_code == IntentCode.TRANSFER_NONE
    assert len(valid.change_set.changes) == 0


def test_handles_empty_changeset():
    builder = ChangeSetBuilder()
    builder.start(intent=IntentCode.TRANSFER_FULL)
    change_set = builder.finish(selector=Selector(state="p:SOMETHING:300", version=300))
    headers = {}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers))

    synchronizer = PollingDataSource(
        poll_interval=0.01, requester=ListBasedRequester(results=iter([polling_result]))
    )
    valid = next(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert valid.state == DataSourceState.VALID
    assert valid.error is None
    assert valid.fallback_to_fdv1 is False
    assert valid.environment_id is None

    assert valid.change_set is not None
    assert len(valid.change_set.changes) == 0
    assert valid.change_set.selector.is_defined()
    assert valid.change_set.selector.version == 300
    assert valid.change_set.selector.state == "p:SOMETHING:300"
    assert valid.change_set.intent_code == IntentCode.TRANSFER_FULL


def test_handles_put_objects():
    builder = ChangeSetBuilder()
    builder.start(intent=IntentCode.TRANSFER_FULL)
    builder.add_put(
        version=100, kind=ObjectKind.FLAG, key="flag-key", obj={"key": "flag-key"}
    )
    change_set = builder.finish(selector=Selector(state="p:SOMETHING:300", version=300))
    headers = {}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers))

    synchronizer = PollingDataSource(
        poll_interval=0.01, requester=ListBasedRequester(results=iter([polling_result]))
    )
    valid = next(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert valid.state == DataSourceState.VALID
    assert valid.error is None
    assert valid.fallback_to_fdv1 is False
    assert valid.environment_id is None

    assert valid.change_set is not None
    assert len(valid.change_set.changes) == 1
    assert valid.change_set.changes[0].action == ChangeType.PUT
    assert valid.change_set.changes[0].kind == ObjectKind.FLAG
    assert valid.change_set.changes[0].key == "flag-key"
    assert valid.change_set.changes[0].object == {"key": "flag-key"}
    assert valid.change_set.changes[0].version == 100
    assert valid.change_set.selector.is_defined()
    assert valid.change_set.selector.version == 300
    assert valid.change_set.selector.state == "p:SOMETHING:300"
    assert valid.change_set.intent_code == IntentCode.TRANSFER_FULL


def test_handles_delete_objects():
    builder = ChangeSetBuilder()
    builder.start(intent=IntentCode.TRANSFER_FULL)
    builder.add_delete(version=101, kind=ObjectKind.FLAG, key="flag-key")
    change_set = builder.finish(selector=Selector(state="p:SOMETHING:300", version=300))
    headers = {}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers))

    synchronizer = PollingDataSource(
        poll_interval=0.01, requester=ListBasedRequester(results=iter([polling_result]))
    )
    valid = next(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert valid.state == DataSourceState.VALID
    assert valid.error is None
    assert valid.fallback_to_fdv1 is False
    assert valid.environment_id is None

    assert valid.change_set is not None
    assert len(valid.change_set.changes) == 1
    assert valid.change_set.changes[0].action == ChangeType.DELETE
    assert valid.change_set.changes[0].kind == ObjectKind.FLAG
    assert valid.change_set.changes[0].key == "flag-key"
    assert valid.change_set.changes[0].version == 101
    assert valid.change_set.selector.is_defined()
    assert valid.change_set.selector.version == 300
    assert valid.change_set.selector.state == "p:SOMETHING:300"
    assert valid.change_set.intent_code == IntentCode.TRANSFER_FULL


def test_generic_error_interrupts_and_recovers():
    builder = ChangeSetBuilder()
    builder.start(intent=IntentCode.TRANSFER_FULL)
    builder.add_delete(version=101, kind=ObjectKind.FLAG, key="flag-key")
    change_set = builder.finish(selector=Selector(state="p:SOMETHING:300", version=300))
    headers = {}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers))

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(
            results=iter([_Fail(error="error for test"), polling_result])
        ),
    )
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))
    interrupted = next(sync)
    valid = next(sync)

    assert interrupted.state == DataSourceState.INTERRUPTED
    assert interrupted.error is not None
    assert interrupted.error.kind == DataSourceErrorKind.NETWORK_ERROR
    assert interrupted.error.status_code == 0
    assert interrupted.error.message == "error for test"
    assert interrupted.fallback_to_fdv1 is False
    assert interrupted.environment_id is None

    assert valid.change_set is not None
    assert len(valid.change_set.changes) == 1
    assert valid.change_set.intent_code == IntentCode.TRANSFER_FULL
    assert valid.change_set.changes[0].action == ChangeType.DELETE


def test_recoverable_error_continues():
    builder = ChangeSetBuilder()
    builder.start(intent=IntentCode.TRANSFER_FULL)
    builder.add_delete(version=101, kind=ObjectKind.FLAG, key="flag-key")
    change_set = builder.finish(selector=Selector(state="p:SOMETHING:300", version=300))
    headers = {}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers))

    _failure = _Fail(
        error="error for test", exception=UnsuccessfulResponseException(status=408)
    )

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(results=iter([_failure, polling_result])),
    )
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))
    interrupted = next(sync)
    valid = next(sync)

    assert interrupted.state == DataSourceState.INTERRUPTED
    assert interrupted.error is not None
    assert interrupted.error.kind == DataSourceErrorKind.ERROR_RESPONSE
    assert interrupted.error.status_code == 408
    assert interrupted.fallback_to_fdv1 is False
    assert interrupted.environment_id is None

    assert valid.state == DataSourceState.VALID
    assert valid.error is None
    assert valid.fallback_to_fdv1 is False
    assert valid.environment_id is None

    assert valid.change_set is not None
    assert len(valid.change_set.changes) == 1
    assert valid.change_set.intent_code == IntentCode.TRANSFER_FULL
    assert valid.change_set.changes[0].action == ChangeType.DELETE


def test_unexpected_error_reports_unexpected_failure_and_stops():
    builder = ChangeSetBuilder()
    builder.start(intent=IntentCode.TRANSFER_FULL)
    builder.add_delete(version=101, kind=ObjectKind.FLAG, key="flag-key")
    change_set = builder.finish(selector=Selector(state="p:SOMETHING:300", version=300))
    headers = {}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers))

    _failure = _Fail(
        error="error for test", exception=UnsuccessfulResponseException(status=401)
    )

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(results=iter([_failure, polling_result])),
    )
    # Poll once and receive a 401.
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))
    interrupted = next(sync)

    # The update reports an unexpected failure.
    assert interrupted.state == DataSourceState.INTERRUPTED
    assert interrupted.unexpected_failure is True
    assert interrupted.error is not None
    assert interrupted.error.kind == DataSourceErrorKind.ERROR_RESPONSE
    assert interrupted.error.status_code == 401
    assert interrupted.fallback_to_fdv1 is False
    assert interrupted.environment_id is None
    assert interrupted.change_set is None

    # The synchronizer makes no further attempt after an unexpected failure.
    with pytest.raises(StopIteration):
        next(sync)


@pytest.mark.parametrize("status", [400, 408, 429, 500, 503])
def test_normal_http_error_is_not_an_unexpected_failure(status):
    _failure = _Fail(
        error="error for test", exception=UnsuccessfulResponseException(status=status)
    )
    polling_result: PollingResult = _Success(value=PollingResponse(ChangeSetBuilder.no_changes(), {}))

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(results=iter([_failure, polling_result])),
    )

    # Poll twice: a normal HTTP error, then a success.
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))
    interrupted = next(sync)
    valid = next(sync)

    # The error is not unexpected, and polling continues after it.
    assert interrupted.state == DataSourceState.INTERRUPTED
    assert interrupted.unexpected_failure is False
    assert valid.state == DataSourceState.VALID


def test_unexpected_error_with_fallback_header_reports_both():
    _failure = _Fail(
        error="error for test",
        exception=UnsuccessfulResponseException(status=401),
        headers={_LD_FD_FALLBACK_HEADER: 'true'},
    )

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(results=iter([_failure])),
    )

    # Run the synchronizer until it stops.
    updates = list(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # One update reports both the unexpected failure and the directive.
    assert len(updates) == 1
    assert updates[0].state == DataSourceState.INTERRUPTED
    assert updates[0].unexpected_failure is True
    assert updates[0].fallback_to_fdv1 is True


def test_second_successful_poll_in_a_row_meets_reset_threshold():
    success: PollingResult = _Success(value=PollingResponse(ChangeSetBuilder.no_changes(), {}))
    failure = _Fail(error="error for test", exception=UnsuccessfulResponseException(status=500))

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(results=iter([success, failure, success, success, success])),
    )

    # Poll five times: a success, a failure, then three successes.
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))
    updates = [next(sync) for _ in range(5)]

    # Only the second success in a row meets the threshold.
    assert [u.reset_threshold_met for u in updates] == [False, False, False, True, False]


def test_envid_from_success_headers():
    """Test that environment ID is captured from successful polling response headers"""
    change_set = ChangeSetBuilder.no_changes()
    headers = {_LD_ENVID_HEADER: 'test-env-polling-123'}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers))

    synchronizer = PollingDataSource(
        poll_interval=0.01, requester=ListBasedRequester(results=iter([polling_result]))
    )

    valid = next(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert valid.state == DataSourceState.VALID
    assert valid.error is None
    assert valid.fallback_to_fdv1 is False
    assert valid.environment_id == 'test-env-polling-123'


def test_envid_from_success_with_changeset():
    """Test that environment ID is captured from polling response with actual changes"""
    builder = ChangeSetBuilder()
    builder.start(intent=IntentCode.TRANSFER_FULL)
    builder.add_put(
        version=100, kind=ObjectKind.FLAG, key="flag-key", obj={"key": "flag-key"}
    )
    change_set = builder.finish(selector=Selector(state="p:SOMETHING:300", version=300))
    headers = {_LD_ENVID_HEADER: 'test-env-456'}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers))

    synchronizer = PollingDataSource(
        poll_interval=0.01, requester=ListBasedRequester(results=iter([polling_result]))
    )
    valid = next(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert valid.state == DataSourceState.VALID
    assert valid.environment_id == 'test-env-456'
    assert valid.change_set is not None
    assert len(valid.change_set.changes) == 1


def test_envid_from_fallback_headers():
    """Test that environment ID is captured when fallback header is present on success"""
    change_set = ChangeSetBuilder.no_changes()
    headers = {
        _LD_ENVID_HEADER: 'test-env-fallback',
        _LD_FD_FALLBACK_HEADER: 'true'
    }
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers))

    synchronizer = PollingDataSource(
        poll_interval=0.01, requester=ListBasedRequester(results=iter([polling_result]))
    )

    valid = next(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    assert valid.state == DataSourceState.VALID
    assert valid.fallback_to_fdv1 is True
    assert valid.environment_id == 'test-env-fallback'


@pytest.mark.parametrize("headers, expected_fallback, expected_ttl", [
    ({_LD_FD_FALLBACK_HEADER: 'true', _LD_FD_FALLBACK_TTL_HEADER: '30'}, True, 30),
    ({_LD_FD_FALLBACK_HEADER: 'TRUE', _LD_FD_FALLBACK_TTL_HEADER: '30'}, True, 30),
    ({_LD_FD_FALLBACK_HEADER: 'true', _LD_FD_FALLBACK_TTL_HEADER: '1.5'}, True, None),
    ({_LD_FD_FALLBACK_HEADER: 'true', _LD_FD_FALLBACK_TTL_HEADER: 'soon'}, True, None),
    ({_LD_FD_FALLBACK_HEADER: 'true'}, True, None),
    ({_LD_FD_FALLBACK_TTL_HEADER: '30'}, False, None),
    ({}, False, None),
])
def test_success_reads_the_fallback_directive_and_ttl(headers, expected_fallback, expected_ttl):
    polling_result: PollingResult = _Success(value=PollingResponse(ChangeSetBuilder.no_changes(), headers))
    synchronizer = PollingDataSource(
        poll_interval=0.01, requester=ListBasedRequester(results=iter([polling_result]))
    )

    # Poll once.
    valid = next(synchronizer.sync(MockSelectorStore(Selector.no_selector())))

    # The update carries the TTL only with the directive, and only when it is a whole number of seconds.
    assert valid.fallback_to_fdv1 is expected_fallback
    assert valid.fallback_ttl == expected_ttl


def test_envid_from_error_headers_recoverable():
    """Test that environment ID is captured from error response headers for recoverable errors"""
    builder = ChangeSetBuilder()
    builder.start(intent=IntentCode.TRANSFER_FULL)
    builder.add_delete(version=101, kind=ObjectKind.FLAG, key="flag-key")
    change_set = builder.finish(selector=Selector(state="p:SOMETHING:300", version=300))
    headers_success = {_LD_ENVID_HEADER: 'test-env-success'}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers_success))

    headers_error = {_LD_ENVID_HEADER: 'test-env-408'}
    _failure = _Fail(
        error="error for test",
        exception=UnsuccessfulResponseException(status=408),
        headers=headers_error
    )

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(results=iter([_failure, polling_result])),
    )
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))
    interrupted = next(sync)
    valid = next(sync)

    assert interrupted.state == DataSourceState.INTERRUPTED
    assert interrupted.environment_id == 'test-env-408'
    assert interrupted.error is not None
    assert interrupted.error.status_code == 408

    assert valid.state == DataSourceState.VALID
    assert valid.environment_id == 'test-env-success'


def test_envid_from_error_headers_unrecoverable():
    """Test that environment ID is captured from error response headers for unrecoverable errors"""
    headers_error = {_LD_ENVID_HEADER: 'test-env-401'}
    _failure = _Fail(
        error="error for test",
        exception=UnsuccessfulResponseException(status=401),
        headers=headers_error
    )

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(results=iter([_failure])),
    )
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))
    interrupted = next(sync)

    assert interrupted.state == DataSourceState.INTERRUPTED
    assert interrupted.environment_id == 'test-env-401'
    assert interrupted.error is not None
    assert interrupted.error.status_code == 401


def test_envid_from_error_with_fallback():
    """Test that environment ID and fallback are captured from error response"""
    headers_error = {
        _LD_ENVID_HEADER: 'test-env-503',
        _LD_FD_FALLBACK_HEADER: 'true',
        _LD_FD_FALLBACK_TTL_HEADER: '30',
    }
    _failure = _Fail(
        error="error for test",
        exception=UnsuccessfulResponseException(status=503),
        headers=headers_error
    )

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(results=iter([_failure])),
    )
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))
    interrupted = next(sync)

    assert interrupted.state == DataSourceState.INTERRUPTED
    assert interrupted.unexpected_failure is False
    assert interrupted.fallback_to_fdv1 is True
    assert interrupted.fallback_ttl == 30
    assert interrupted.environment_id == 'test-env-503'


def test_envid_from_generic_error_with_headers():
    """Test that environment ID is captured from generic errors with headers"""
    builder = ChangeSetBuilder()
    builder.start(intent=IntentCode.TRANSFER_FULL)
    change_set = builder.finish(selector=Selector(state="p:SOMETHING:300", version=300))
    headers_success = {}
    polling_result: PollingResult = _Success(value=PollingResponse(change_set, headers_success))

    headers_error = {_LD_ENVID_HEADER: 'test-env-generic'}
    _failure = _Fail(error="generic error for test", headers=headers_error)

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(results=iter([_failure, polling_result])),
    )
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))
    interrupted = next(sync)
    valid = next(sync)

    assert interrupted.state == DataSourceState.INTERRUPTED
    assert interrupted.environment_id == 'test-env-generic'
    assert interrupted.error is not None
    assert interrupted.error.kind == DataSourceErrorKind.NETWORK_ERROR

    assert valid.state == DataSourceState.VALID


def test_synchronizer_generic_error_with_fallback_header_keeps_polling():
    # The first poll fails with a non-HTTP error, such as malformed JSON, that carries the directive.
    headers_error = {
        _LD_ENVID_HEADER: 'test-env-generic',
        _LD_FD_FALLBACK_HEADER: 'true',
        _LD_FD_FALLBACK_TTL_HEADER: '30',
    }
    _failure = _Fail(error="malformed body", headers=headers_error)
    # The second poll succeeds.
    success: PollingResult = _Success(value=PollingResponse(ChangeSetBuilder.no_changes(), {}))

    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=ListBasedRequester(results=iter([_failure, success])),
    )
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))

    # The first update reports the failure and carries the directive and its TTL.
    interrupted = next(sync)
    assert interrupted.state == DataSourceState.INTERRUPTED
    assert interrupted.unexpected_failure is False
    assert interrupted.fallback_to_fdv1 is True
    assert interrupted.fallback_ttl == 30
    assert interrupted.environment_id == 'test-env-generic'
    assert interrupted.error is not None
    assert interrupted.error.kind == DataSourceErrorKind.NETWORK_ERROR

    # The synchronizer keeps polling after the directive.
    valid = next(sync)
    assert valid.state == DataSourceState.VALID


@pytest.mark.parametrize("goodbye, expected_ttl", [
    (Goodbye(reason="test reason", fallback_to_fdv1=True, fallback_ttl=60), 60),
    (Goodbye(reason="test reason"), 30),
])
def test_goodbye_in_a_response_with_a_directive_halts_with_directive(goodbye, expected_ttl):
    # The response headers carry a directive with a TTL of 30 seconds.
    headers = {_LD_FD_FALLBACK_HEADER: 'true', _LD_FD_FALLBACK_TTL_HEADER: '30'}
    polling_result: PollingResult = _Success(
        value=PollingResponse(ChangeSetBuilder.no_changes(), headers, goodbye=goodbye)
    )
    synchronizer = PollingDataSource(
        poll_interval=0.01, requester=ListBasedRequester(results=iter([polling_result]))
    )

    # Take the update from the poll that returns the goodbye.
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))
    update = next(sync)

    # The update is interrupted and carries the directive, with the goodbye's TTL if it has one.
    assert update.state == DataSourceState.INTERRUPTED
    assert update.fallback_to_fdv1 is True
    assert update.fallback_ttl == expected_ttl

    # The synchronizer stops after the goodbye.
    assert next(sync, None) is None


def test_goodbye_without_fallback_ttl_yields_no_update():
    # The first poll returns a goodbye without a directive.
    goodbye = Goodbye(reason="test reason")
    goodbye_result: PollingResult = _Success(
        value=PollingResponse(ChangeSetBuilder.no_changes(), {}, goodbye=goodbye)
    )

    # The second poll returns a flag.
    builder = ChangeSetBuilder()
    builder.start(intent=IntentCode.TRANSFER_FULL)
    builder.add_put(version=100, kind=ObjectKind.FLAG, key="flag-key", obj={"key": "flag-key"})
    change_set = builder.finish(selector=Selector(state="p:SOMETHING:300", version=300))
    success: PollingResult = _Success(value=PollingResponse(change_set, {}))

    synchronizer = PollingDataSource(
        poll_interval=0.01, requester=ListBasedRequester(results=iter([goodbye_result, success]))
    )

    # The first update carries the flag from the second poll.
    update = next(synchronizer.sync(MockSelectorStore(Selector.no_selector())))
    assert update.state == DataSourceState.VALID
    assert update.change_set == change_set


class RaisingThenListBasedRequester(ListBasedRequester):
    """Raises on the first fetch, then returns the given results."""

    def __init__(self, results: Iterator[PollingResult]):
        super().__init__(results)
        self._raised = False

    def fetch(self, selector: Optional[Selector]) -> PollingResult:
        if not self._raised:
            self._raised = True
            raise ConnectionError("connection refused")
        return super().fetch(selector)


def test_requester_exception_interrupts_and_recovers():
    change_set = ChangeSetBuilder.no_changes()
    synchronizer = PollingDataSource(
        poll_interval=0.01,
        requester=RaisingThenListBasedRequester(results=iter([_Success(value=PollingResponse(change_set, {}))])),
    )
    sync = synchronizer.sync(MockSelectorStore(Selector.no_selector()))

    interrupted = next(sync)
    valid = next(sync)

    assert interrupted.state == DataSourceState.INTERRUPTED
    assert interrupted.error is not None
    assert interrupted.error.kind == DataSourceErrorKind.NETWORK_ERROR
    assert interrupted.error.status_code == 0
    assert "connection refused" in interrupted.error.message
    assert interrupted.fallback_to_fdv1 is False
    assert valid.state == DataSourceState.VALID


def test_sync_does_not_poll_when_stopped_before_it_starts():
    requester = ListBasedRequester(results=iter([]))
    synchronizer = PollingDataSource(poll_interval=0.01, requester=requester)

    synchronizer.stop()

    # The requester has no results, so a poll would yield an INTERRUPTED update.
    assert next(synchronizer.sync(MockSelectorStore(Selector.no_selector())), None) is None
