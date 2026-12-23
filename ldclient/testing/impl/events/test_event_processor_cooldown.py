"""
Delivery cooldown behavior of the threaded event processor.
"""

import json
import logging
import queue
import threading
import time

import pytest

from ldclient.config import Config
from ldclient.context import Context
from ldclient.impl.events.delivery_cooldown import (
    COOLDOWN_INITIAL_WINDOW_SECONDS,
    DeliveryCooldownTracker
)
from ldclient.impl.events.diagnostics import (
    _DiagnosticAccumulator,
    create_diagnostic_id
)
from ldclient.impl.events.event_processor import (
    DefaultEventProcessor,
    EventDispatcher
)
from ldclient.impl.events.types import (
    EventInputCustom,
    EventInputEvaluation,
    EventInputIdentify
)
from ldclient.testing.builders import FlagBuilder
from ldclient.testing.impl.events.test_delivery_cooldown import FakeClock
from ldclient.testing.stub_util import MockHttp, MockResponse

context = Context.builder('userkey').name('Red').build()
other_context = Context.create('otherUser')
flag = FlagBuilder('flagkey').version(2).build()
timestamp = 10000


class CooldownTestProcessor:
    """A threaded processor whose cooldown tracker reads a fake clock."""

    def __init__(self, diagnostics=False, initial_status=200):
        self.clock = FakeClock()
        self.tracker = DeliveryCooldownTracker(self.clock.now)
        self.http = MockHttp()
        # Set before the processor exists, so it also applies to the initial diagnostic event.
        self.http.set_response_status(initial_status)
        # A long flush interval keeps the scheduled flush out of the tests.
        config = Config(sdk_key='SDK_KEY', diagnostic_opt_out=not diagnostics, flush_interval=3600, enable_event_compression=False)
        self.diagnostic_accumulator = _DiagnosticAccumulator(create_diagnostic_id(config)) if diagnostics else None

        def dispatcher(inbox, config, http, diagnostic_accumulator):
            self.dispatcher = EventDispatcher(inbox, config, http, diagnostic_accumulator, cooldown=self.tracker)
            return self.dispatcher

        self.ep = DefaultEventProcessor(config, self.http, dispatcher, self.diagnostic_accumulator)

    def flush(self):
        self.ep.flush()
        self.ep._wait_until_inactive()

    def send_and_flush(self, event):
        self.ep.send_event(event)
        self.flush()

    def payloads(self):
        """Returns each analytics payload posted since the last reset, as a list of events.
        Diagnostic events, which are posted as a single object, are left out."""
        bodies = [json.loads(body) for _, body in self.http.recorded_requests if body is not None]
        return [b for b in bodies if isinstance(b, list)]

    def open_window(self, status=401):
        self.http.set_response_status(status)
        self.send_and_flush(EventInputIdentify(timestamp, other_context))
        assert self.tracker.in_cooldown()
        self.http.reset()
        self.http.set_response_status(202)

    def pass_window(self):
        self.clock.advance(self.tracker.remaining() + 1)


@pytest.fixture
def processor():
    p = CooldownTestProcessor()
    yield p
    p.ep.stop()


def evaluation(ctx):
    return EventInputEvaluation(timestamp, ctx, flag.key, flag, 1, 'value', None, 'default', None, False)


def kinds(payload):
    return [e['kind'] for e in payload]


@pytest.mark.parametrize('status', [401, 403, 404])
def test_unexpected_error_enters_cooldown_and_delivery_resumes_after_window(processor, status, caplog):
    processor.open_window(status)

    # An in-window flush makes no delivery attempt.
    processor.send_and_flush(EventInputCustom(timestamp, context, 'in-window'))
    assert processor.http.recorded_requests == []

    # Once the window has elapsed, delivery resumes: a fresh event is delivered by the probe, and
    # the discarded in-window event is not resurrected.
    processor.pass_window()
    with caplog.at_level(logging.INFO):
        processor.send_and_flush(EventInputCustom(timestamp, context, 'post-window'))
    payloads = processor.payloads()
    assert len(payloads) == 1
    assert [e.get('key') for e in payloads[0] if e['kind'] == 'custom'] == ['post-window']
    assert "Event delivery resumed after cooldown" in caplog.text


def test_window_open_logs_its_length(processor, caplog):
    with caplog.at_level(logging.ERROR):
        processor.open_window()
    assert "event delivery will not be attempted for the next %d seconds" % COOLDOWN_INITIAL_WINDOW_SECONDS in caplog.text


def test_payload_too_large_does_not_cool_down(processor):
    processor.http.set_response_status(413)
    processor.send_and_flush(EventInputIdentify(timestamp, context))
    assert len(processor.http.recorded_requests) == 1, "a 413 is not retried"
    assert not processor.tracker.in_cooldown()

    processor.http.reset()
    processor.http.set_response_status(202)
    processor.send_and_flush(EventInputIdentify(timestamp, other_context))
    assert len(processor.payloads()) == 1, "delivery continues after a 413"


def test_recoverable_failure_does_not_enter_cooldown(processor):
    processor.http.set_response_status(503)
    processor.send_and_flush(EventInputIdentify(timestamp, context))
    assert len(processor.http.recorded_requests) == 2, "a recoverable failure is retried once"
    assert not processor.tracker.in_cooldown()

    processor.http.reset()
    processor.http.set_response_status(202)
    processor.send_and_flush(EventInputIdentify(timestamp, other_context))
    assert len(processor.payloads()) == 1


def test_unexpected_error_on_the_retry_opens_a_window(processor):
    # The first attempt fails recoverably and the retry is refused with an unexpected error.
    responses = iter([503, 401])
    processor.http.set_response_func(lambda: MockResponse(next(responses), {}))
    processor.send_and_flush(EventInputIdentify(timestamp, context))
    assert len(processor.http.recorded_requests) == 2
    assert processor.tracker.remaining() == COOLDOWN_INITIAL_WINDOW_SECONDS


def test_two_consecutive_successes_after_a_window_reset_the_ladder(processor):
    processor.open_window()
    processor.pass_window()
    processor.send_and_flush(EventInputCustom(timestamp, context, 'probe'))
    processor.send_and_flush(EventInputCustom(timestamp, context, 'second-success'))

    # The ladder has reset, so the next unexpected failure opens the initial window again.
    processor.http.set_response_status(401)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'failure'))
    assert processor.tracker.remaining() == COOLDOWN_INITIAL_WINDOW_SECONDS


def test_evaluations_during_a_window_are_counted_in_the_probes_summary(processor):
    processor.open_window()

    # Evaluations recorded during the window, with no flush before it ends, still update the
    # summary counters.
    processor.ep.send_event(evaluation(context))
    processor.ep.send_event(evaluation(context))
    processor.ep._wait_until_inactive()
    processor.pass_window()
    processor.flush()

    payloads = processor.payloads()
    assert len(payloads) == 1
    summary = [e for e in payloads[0] if e['kind'] == 'summary'][0]
    assert sum(c['count'] for c in summary['features'][flag.key]['counters']) == 2


def test_probe_failure_opens_longer_window(processor):
    processor.open_window()
    processor.pass_window()

    # The probe after the first window fails again; the second window is doubled.
    processor.http.set_response_status(401)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'probe'))
    assert processor.tracker.remaining() == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS

    # A flush that would be past a first window is still inside the second.
    processor.http.reset()
    processor.http.set_response_status(202)
    processor.clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS + 1)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'in-second-window'))
    assert processor.http.recorded_requests == []


def test_shutdown_during_cooldown_makes_no_delivery_attempt():
    p = CooldownTestProcessor()
    p.open_window()

    # The shutdown flush is in-window, so the buffered event is discarded without a network attempt.
    p.ep.send_event(EventInputCustom(timestamp, context, 'at-shutdown'))
    p.ep.stop()
    assert p.http.recorded_requests == []


def test_window_open_forgets_even_delivered_introductions(processor):
    # Introduce the context successfully before any window exists.
    processor.http.set_response_status(202)
    processor.send_and_flush(evaluation(context))
    assert 'index' in kinds(processor.payloads()[0])

    # Opening a window forgets every context key, including ones whose index events were
    # delivered: the dispatcher cannot see which contexts the refused batch carried.
    processor.open_window()
    processor.pass_window()
    processor.send_and_flush(evaluation(context))
    assert 'index' in kinds(processor.payloads()[0])


def test_index_event_in_window_discard_forgets_the_context(processor):
    processor.open_window()

    # The context is first seen inside the window, so its index event is in the discarded batch.
    processor.send_and_flush(evaluation(context))
    assert processor.http.recorded_requests == []

    processor.pass_window()
    processor.send_and_flush(evaluation(context))
    assert kinds(processor.payloads()[0]) == ['index', 'summary']


def test_identify_only_in_window_discard_forgets_the_context(processor):
    processor.open_window()

    # An identify event is a context introduction just as an index event is.
    processor.send_and_flush(EventInputIdentify(timestamp, context))
    assert processor.http.recorded_requests == []

    processor.pass_window()
    processor.send_and_flush(evaluation(context))
    assert kinds(processor.payloads()[0]) == ['index', 'summary']


def test_in_window_flush_with_nothing_buffered_does_nothing(processor, caplog):
    processor.open_window()
    with caplog.at_level(logging.DEBUG):
        processor.flush()
    assert processor.http.recorded_requests == []
    assert "Discarded" not in caplog.text


def test_discard_logs_warning_once_per_window_then_debug(processor, caplog):
    def discard_lines(level):
        return [r for r in caplog.records if r.levelno == level and "Discarded" in r.getMessage()]

    with caplog.at_level(logging.DEBUG):
        processor.open_window()
        for i in range(3):
            processor.send_and_flush(EventInputCustom(timestamp, context, 'in-window-%d' % i))
        assert len(discard_lines(logging.WARNING)) == 1
        assert len(discard_lines(logging.DEBUG)) == 2

        # A second window gets its own single warning.
        processor.pass_window()
        processor.http.set_response_status(401)
        processor.send_and_flush(EventInputCustom(timestamp, context, 'probe'))
        processor.send_and_flush(EventInputCustom(timestamp, context, 'in-second-window'))
        assert len(discard_lines(logging.WARNING)) == 2


def test_sender_exception_breaks_the_success_streak(processor):
    def raise_error():
        raise Exception("connection refused")

    processor.open_window()
    processor.pass_window()
    processor.send_and_flush(EventInputCustom(timestamp, context, 'probe'))  # the probe succeeds; streak 1

    # A delivery that fails with a transport error on both attempts is an ordinary failure.
    processor.http.set_response_func(raise_error)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'lost'))
    assert not processor.tracker.in_cooldown()
    processor.http.set_response_func(None)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'second-success'))

    # Success, failure, success: not two consecutive successes, so the ladder did not reset and the
    # next unexpected failure opens the doubled window.
    processor.http.set_response_status(401)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'failure'))
    assert processor.tracker.remaining() == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


def test_payload_too_large_breaks_the_success_streak(processor):
    processor.open_window()
    processor.pass_window()
    processor.send_and_flush(EventInputCustom(timestamp, context, 'probe'))  # the probe succeeds; streak 1

    # A 413 is an ordinary failure: no window, but the dropped payload still breaks the streak.
    processor.http.set_response_status(413)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'refused'))
    processor.http.set_response_status(202)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'second-success'))

    # Success, failure, success: not two consecutive successes, so the ladder did not reset and the
    # next unexpected failure opens the doubled window.
    processor.http.set_response_status(401)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'failure'))
    assert processor.tracker.remaining() == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


@pytest.mark.parametrize('status', [401, 503])
def test_server_time_is_taken_only_from_successful_deliveries(processor, status):
    processor.http.set_server_time(123456789000)
    processor.http.set_response_status(status)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'refused'))
    assert processor.dispatcher._last_known_past_time == 0

    # A 401 opened a window; move past it so the next delivery is attempted.
    processor.http.set_response_status(202)
    processor.pass_window()
    processor.send_and_flush(EventInputCustom(timestamp, context, 'accepted'))
    assert processor.dispatcher._last_known_past_time == 123456789000


def test_diagnostic_failure_does_not_open_a_cooldown_window():
    # The initial diagnostic event is refused with a 401. Diagnostic deliveries never affect the
    # cooldown, so analytics delivery is unaffected.
    p = CooldownTestProcessor(diagnostics=True, initial_status=401)
    try:
        p.ep._wait_until_inactive()
        assert len(p.http.recorded_requests) == 1, "the initial diagnostic event was posted"
        assert not p.tracker.in_cooldown()

        p.http.set_response_status(202)
        p.send_and_flush(EventInputCustom(timestamp, context, 'analytics'))
        assert len(p.payloads()) == 1
    finally:
        p.ep.stop()


def test_diagnostic_outcomes_do_not_affect_an_open_cooldown_window():
    p = CooldownTestProcessor(diagnostics=True)
    try:
        p.ep._wait_until_inactive()
        p.open_window()
        remaining_before = p.tracker.remaining()

        # A periodic diagnostic event is delivered successfully during the window.
        p.ep._send_diagnostic()
        p.ep._wait_until_inactive()
        assert len(p.http.recorded_requests) == 1, "the diagnostic event was posted"
        assert p.tracker.in_cooldown()
        assert p.tracker.remaining() == remaining_before
    finally:
        p.ep.stop()


def test_simultaneous_failures_across_all_workers_step_the_ladder_once(processor):
    # Five deliveries are in flight at once, one per flush worker, and are all refused with a 401.
    release = threading.Event()

    def held_unauthorized():
        release.wait(5)
        return MockResponse(401, {})

    processor.http.set_response_func(held_unauthorized)
    for i in range(5):
        processor.ep.send_event(EventInputCustom(timestamp, context, 'batch-%d' % i))
        processor.ep.flush()
    deadline = time.time() + 5
    while len(processor.http.recorded_requests) < 5 and time.time() < deadline:
        time.sleep(0.01)
    assert len(processor.http.recorded_requests) == 5, "all five deliveries are in flight"
    release.set()
    processor.ep._wait_until_inactive()

    # One incident opens one window: the ladder stepped once, so the next failed probe opens the
    # second rung rather than a later one.
    assert processor.tracker.remaining() == COOLDOWN_INITIAL_WINDOW_SECONDS
    processor.http.set_response_func(None)
    processor.http.set_response_status(401)
    processor.pass_window()
    processor.send_and_flush(EventInputCustom(timestamp, context, 'probe'))
    assert processor.tracker.remaining() == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


def test_discard_without_introductions_keeps_context_keys(processor):
    processor.open_window()
    # Process the context-keys flush that the window's opening requested, so the main loop is idle.
    processor.ep._wait_until_inactive()

    # The context is already known, so a custom event for it carries no index event, and its
    # in-window discard must not make the processor forget the context.
    processor.dispatcher._context_keys.put(context.fully_qualified_key, True)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'in-window'))
    assert processor.http.recorded_requests == []
    assert processor.dispatcher._context_keys.get(context.fully_qualified_key) is True


def test_formatting_exception_breaks_the_success_streak(processor):
    processor.open_window()
    processor.pass_window()
    processor.send_and_flush(EventInputCustom(timestamp, context, 'probe'))  # the probe succeeds; streak 1

    # The batch cannot be serialized, so it is never posted: an ordinary failure.
    formatter = processor.dispatcher._formatter
    original = formatter.make_output_events

    def fail_once(events, summary):
        formatter.make_output_events = original
        raise Exception("serialization failed")

    formatter.make_output_events = fail_once
    processor.http.reset()
    processor.send_and_flush(EventInputCustom(timestamp, context, 'unserializable'))
    assert processor.http.recorded_requests == []
    processor.send_and_flush(EventInputCustom(timestamp, context, 'second-success'))

    # Success, failure, success: not two consecutive successes, so the ladder did not reset.
    processor.http.set_response_status(401)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'failure'))
    assert processor.tracker.remaining() == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


@pytest.mark.parametrize('probe_status', [503, 202])
def test_discard_warns_again_after_the_previous_window_ended(processor, caplog, probe_status):
    def discard_warnings():
        return [r for r in caplog.records if r.levelno == logging.WARNING and "Discarded" in r.getMessage()]

    with caplog.at_level(logging.DEBUG):
        processor.open_window()
        processor.send_and_flush(EventInputCustom(timestamp, context, 'in-first-window'))
        assert len(discard_warnings()) == 1

        # The window ends with a probe that fails recoverably or succeeds; a later incident opens a
        # new window, whose first discard warns again.
        processor.pass_window()
        processor.http.set_response_status(probe_status)
        processor.send_and_flush(EventInputCustom(timestamp, context, 'probe'))
        assert not processor.tracker.in_cooldown()
        processor.http.set_response_status(401)
        processor.send_and_flush(EventInputCustom(timestamp, context, 'second-incident'))
        processor.send_and_flush(EventInputCustom(timestamp, context, 'in-second-window'))
        assert len(discard_warnings()) == 2


def test_in_window_discard_reports_zero_events_in_last_batch():
    p = CooldownTestProcessor(diagnostics=True)
    try:
        p.open_window()
        p.diagnostic_accumulator.record_events_in_batch(5)
        p.send_and_flush(EventInputCustom(timestamp, context, 'in-window'))
        event = p.diagnostic_accumulator.create_event_and_reset(0, 0)
        assert event['eventsInLastBatch'] == 0
    finally:
        p.ep.stop()


def test_failure_of_a_concurrent_delivery_after_the_probe_succeeds_opens_no_window(processor):
    # Two deliveries leave after the window: the probe, and a second flush that shares its window token.
    processor.open_window()
    processor.pass_window()
    release_probe = threading.Event()
    calls = []

    def respond():
        calls.append(None)
        if len(calls) == 1:
            release_probe.wait(5)
            return MockResponse(202, {})
        # Refuse the second delivery only after the probe's success has ended the window.
        deadline = time.time() + 5
        while processor.tracker._window_end is not None and time.time() < deadline:
            time.sleep(0.01)
        return MockResponse(401, {})

    processor.http.set_response_func(respond)
    processor.ep.send_event(EventInputCustom(timestamp, context, 'probe'))
    processor.ep.flush()
    processor.ep.send_event(EventInputCustom(timestamp, context, 'sibling'))
    processor.ep.flush()
    deadline = time.time() + 5
    while len(processor.http.recorded_requests) < 2 and time.time() < deadline:
        time.sleep(0.01)
    assert len(processor.http.recorded_requests) == 2, "both deliveries are in flight"
    release_probe.set()
    processor.ep._wait_until_inactive()

    # The sibling's window token went stale when the probe ended the window, so its 401 opens nothing but
    # still breaks the success streak: the next unexpected failure opens the doubled window.
    assert not processor.tracker.in_cooldown()
    processor.http.set_response_func(None)
    processor.http.set_response_status(401)
    processor.send_and_flush(EventInputCustom(timestamp, context, 'failure'))
    assert processor.tracker.remaining() == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


def test_context_keys_are_forgotten_when_the_inbox_is_too_full_to_request_it(processor, caplog):
    def full_inbox(message):
        raise queue.Full()

    # The request to forget the context keys cannot be posted, as when the inbox is full.
    processor.dispatcher._inbox_put = full_inbox

    # The refused batch carries the context's only introduction.
    processor.http.set_response_status(401)
    with caplog.at_level(logging.DEBUG):
        processor.send_and_flush(evaluation(context))
    assert processor.tracker.in_cooldown()
    assert "context keys will be forgotten before the next message is handled instead" in caplog.text

    # After the window, the context is introduced again.
    processor.http.reset()
    processor.http.set_response_status(202)
    processor.pass_window()
    processor.send_and_flush(evaluation(context))
    assert kinds(processor.payloads()[0]) == ['index', 'summary']


def test_exception_while_handling_a_delivery_result_is_logged_and_delivery_continues(processor, caplog):
    def raise_error(r, window_token):
        raise Exception("handler failure")

    processor.dispatcher._handle_response = raise_error
    with caplog.at_level(logging.WARNING):
        processor.send_and_flush(EventInputCustom(timestamp, context, 'first'))
    assert "while handling an event delivery result" in caplog.text

    del processor.dispatcher._handle_response
    processor.http.reset()
    processor.send_and_flush(EventInputCustom(timestamp, context, 'second'))
    assert len(processor.payloads()) == 1
