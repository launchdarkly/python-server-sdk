"""
Shared data types and pure-transform helpers for the analytics event processors.

These classes contain no I/O and are used by both the sync (event_processor.py)
and async (async_event_processor.py) implementations.
"""

import math
import queue
import threading
from calendar import timegm
from collections import namedtuple
from email.utils import parsedate
from typing import Any, Callable, Dict, List, Optional

from ldclient.config import PrivateAttributesConfig
from ldclient.context import Context
from ldclient.impl.events.delivery_cooldown import (
    DeliveryCooldownTracker,
    WindowToken
)
from ldclient.impl.events.event_context_formatter import EventContextFormatter
from ldclient.impl.events.event_summarizer import EventSummarizer, EventSummary
from ldclient.impl.events.types import (
    EventInput,
    EventInputCustom,
    EventInputEvaluation,
    EventInputIdentify
)
from ldclient.impl.lru_cache import SimpleLRUCache
from ldclient.impl.retry import FailureKind, classify_http_status
from ldclient.impl.sampler import Sampler
from ldclient.impl.util import (
    current_time_millis,
    http_error_description,
    log,
    timedelta_millis
)
from ldclient.migrations.tracker import MigrationOpEvent

# Analytics event schema version sent to LaunchDarkly via the X-LaunchDarkly-Event-Schema header.
CURRENT_EVENT_SCHEMA = 4


class DebugEvent:
    __slots__ = ['original_input']

    def __init__(self, original_input: EventInputEvaluation):
        self.original_input = original_input


class IndexEvent:
    __slots__ = ['timestamp', 'context']

    def __init__(self, timestamp: int, context: Context):
        self.timestamp = timestamp
        self.context = context


FlushPayload = namedtuple('FlushPayload', ['events', 'summary'])

EventProcessorMessage = namedtuple('EventProcessorMessage', ['type', 'param'])


class EventBuffer:
    """In-memory buffer that accumulates events and their summary until flush. Performs no I/O."""

    def __init__(self, capacity: int):
        self._capacity = capacity
        self._events: List[Any] = []
        self._summarizer = EventSummarizer()
        self._exceeded_capacity = False
        self._dropped_events = 0

    def add_event(self, event: Any):
        if len(self._events) >= self._capacity:
            self._dropped_events += 1
            if not self._exceeded_capacity:
                log.warning("Exceeded event queue capacity. Increase capacity to avoid dropping events.")
                self._exceeded_capacity = True
        else:
            self._events.append(event)
            self._exceeded_capacity = False

    def add_to_summary(self, event: EventInputEvaluation):
        self._summarizer.summarize_event(event)

    def get_and_clear_dropped_count(self) -> int:
        count = self._dropped_events
        self._dropped_events = 0
        return count

    def get_payload(self) -> FlushPayload:
        return FlushPayload(self._events, self._summarizer.snapshot())

    def clear(self):
        self._events = []
        self._summarizer.clear()


class EventOutputFormatter:
    """Transforms buffered events into the output payload sent to LaunchDarkly. Performs no I/O."""

    def __init__(self, config: PrivateAttributesConfig):
        self._context_formatter = EventContextFormatter(
            config.all_attributes_private, config.private_attributes
        )

    def make_output_events(self, events: List[Any], summary: EventSummary):
        events_out = [self.make_output_event(e) for e in events]
        if not summary.is_empty():
            events_out.append(self.make_summary_event(summary))
        return events_out

    def make_output_event(self, e: Any):
        if isinstance(e, EventInputEvaluation):
            out = self._base_eval_props(e, 'feature')
            out['context'] = self._process_context(e.context, True)
            return out
        elif isinstance(e, DebugEvent):
            out = self._base_eval_props(e.original_input, 'debug')
            out['context'] = self._process_context(e.original_input.context, False)
            return out
        elif isinstance(e, EventInputIdentify):
            return {
                'kind': 'identify',
                'creationDate': e.timestamp,
                'context': self._process_context(e.context, False),
            }
        elif isinstance(e, IndexEvent):
            return {
                'kind': 'index',
                'creationDate': e.timestamp,
                'context': self._process_context(e.context, False),
            }
        elif isinstance(e, EventInputCustom):
            out = {
                'kind': 'custom',
                'creationDate': e.timestamp,
                'key': e.key,
                'context': self._process_context(e.context, True),
            }
            if e.data is not None:
                out['data'] = e.data
            if e.metric_value is not None:
                out['metricValue'] = e.metric_value
            return out
        elif isinstance(e, MigrationOpEvent):
            out = {
                'kind': 'migration_op',
                'creationDate': e.timestamp,
                'operation': e.operation.value,
                'context': self._process_context(e.context, True),
                'evaluation': {'key': e.key, 'value': e.detail.value},
            }
            if e.flag is not None:
                out["evaluation"]["version"] = e.flag.version
            if e.default_stage:
                out["evaluation"]["default"] = e.default_stage.value
            if e.detail.variation_index is not None:
                out["evaluation"]["variation"] = e.detail.variation_index
            if e.detail.reason is not None:
                out["evaluation"]["reason"] = e.detail.reason
            if e.sampling_ratio is not None and e.sampling_ratio != 1:
                out["samplingRatio"] = e.sampling_ratio

            measurements: List[Dict] = []
            if len(e.invoked) > 0:
                measurements.append({"key": "invoked", "values": {o.value: True for o in e.invoked}})
            if e.consistent is not None:
                measurement = {"key": "consistent", "value": e.consistent}
                if e.consistent_ratio is not None and e.consistent_ratio != 1:
                    measurement["samplingRatio"] = e.consistent_ratio
                measurements.append(measurement)
            if len(e.latencies) > 0:
                measurements.append({"key": "latency_ms", "values": {o.value: timedelta_millis(d) for o, d in e.latencies.items()}})
            if len(e.errors) > 0:
                measurements.append({"key": "error", "values": {o.value: True for o in e.errors}})
            if measurements:
                out["measurements"] = measurements
            return out
        return None

    def make_summary_event(self, summary: EventSummary):
        """Transform summarizer data into the format used for the event payload."""
        flags_out: Dict[str, Any] = {}
        for key, flag_data in summary.flags.items():
            flag_data_out = {
                'default': flag_data.default,
                'contextKinds': list(flag_data.context_kinds),
            }
            counters = []
            for ckey, cval in flag_data.counters.items():
                variation, version, override_affected = ckey
                counter = {'count': cval.count, 'value': cval.value}
                if variation is not None:
                    counter['variation'] = variation
                if version is None:
                    counter['unknown'] = True
                else:
                    counter['version'] = version
                # The marker is present only when true, like the unknown marker.
                if override_affected:
                    counter['overrideAffected'] = True
                counters.append(counter)
            flag_data_out['counters'] = counters
            flags_out[key] = flag_data_out
        return {
            'kind': 'summary',
            'startDate': summary.start_date,
            'endDate': summary.end_date,
            'features': flags_out,
        }

    def _process_context(self, context: Context, redact_anonymous: bool):
        if redact_anonymous:
            return self._context_formatter.format_context_redact_anonymous(context)
        return self._context_formatter.format_context(context)

    def _context_keys(self, context: Context):
        out = {}
        for i in range(context.individual_context_count):
            c = context.get_individual_context(i)
            if c is not None:
                out[c.kind] = c.key
        return out

    def _base_eval_props(self, e: EventInputEvaluation, kind: str) -> dict:
        out = {
            'kind': kind,
            'creationDate': e.timestamp,
            'key': e.key,
            'value': e.value,
            'default': e.default_value,
        }
        if e.flag is not None:
            out['version'] = e.flag.version
        if e.variation is not None:
            out['variation'] = e.variation
        if e.reason is not None:
            out['reason'] = e.reason
        if e.prereq_of is not None:
            out['prereqOf'] = e.prereq_of.key
        return out


class EventDispatcherBase:
    """
    Pure event-handling methods shared by the sync and async EventDispatcher
    implementations. These methods perform no I/O.

    This class does not define ``__init__``. Subclasses are responsible for
    setting the following attributes, which these methods rely on:
    ``_cooldown`` (a :class:`DeliveryCooldownTracker`), ``_inbox_put`` (posts a
    message to the main loop's inbox without blocking, raising ``queue.Full``
    if it is full), ``_outbox`` (an :class:`EventBuffer`),
    ``_sampler``, ``_context_keys``, ``_context_keys_clear_pending`` (a
    :class:`threading.Event`), ``_last_known_past_time``,
    ``_omit_anonymous_contexts``, ``_deduplicated_contexts``, and
    ``_diagnostic_accumulator``. The main loop calls
    :meth:`_clear_context_keys_if_pending` before it handles each message.
    """

    _cooldown: DeliveryCooldownTracker
    _inbox_put: Callable[[EventProcessorMessage], None]
    _outbox: EventBuffer
    _sampler: Sampler
    _context_keys: SimpleLRUCache
    # Set when a request to forget the context keys could not be posted because the inbox was full.
    _context_keys_clear_pending: threading.Event
    _last_known_past_time: int
    _omit_anonymous_contexts: bool
    _deduplicated_contexts: int
    _diagnostic_accumulator: Any

    def _process_event(self, event: EventInput):
        # Decide whether to add the event to the payload. Feature events may be added twice, once for
        # the event (if tracked) and once for debugging.
        context: Optional[Context] = None
        full_event: Any = None
        debug_event: Optional[DebugEvent] = None
        sampling_ratio = 1 if event.sampling_ratio is None else event.sampling_ratio

        # A migration op event carries its full context but takes no part in context deduplication:
        # it emits no index event and does not mark its context as seen, so a later feature or
        # custom event for the context still introduces it, even if this event is sampled out.
        if isinstance(event, MigrationOpEvent):
            if self._sampler.sample(sampling_ratio):
                self._outbox.add_event(event)
            return

        if isinstance(event, EventInputEvaluation):
            context = event.context
            if not event.exclude_from_summaries:
                self._outbox.add_to_summary(event)
            # An override-affected evaluation appears only in the summary counters. It produces
            # no individual feature event and no debug event, even when the flag requests them.
            if event.track_events and not event.override_affected:
                full_event = event
            if not event.override_affected and self._should_debug_event(event):
                debug_event = DebugEvent(event)
        elif isinstance(event, EventInputIdentify):
            if self._omit_anonymous_contexts:
                context = event.context.without_anonymous_contexts()
                if not context.valid:
                    return

                event = EventInputIdentify(event.timestamp, context, event.sampling_ratio)

            full_event = event
        elif isinstance(event, EventInputCustom):
            context = event.context
            full_event = event

        self._get_indexable_context(event, lambda c: self._outbox.add_event(IndexEvent(event.timestamp, c)))

        if full_event and self._sampler.sample(sampling_ratio):
            self._outbox.add_event(full_event)

        if debug_event and self._sampler.sample(sampling_ratio):
            self._outbox.add_event(debug_event)

    def _get_indexable_context(self, event: EventInput, block: Callable[[Context], None]):
        if event.context is None:
            return

        context = event.context
        if self._omit_anonymous_contexts:
            context = context.without_anonymous_contexts()

        if not context.valid:
            return

        already_seen = self._context_keys.put(context.fully_qualified_key, True)
        if already_seen:
            self._deduplicated_contexts += 1
            return
        elif isinstance(event, EventInputIdentify):
            return

        block(context)

    def _should_debug_event(self, event: EventInputEvaluation):
        if event.flag is None:
            return False
        debug_until = event.flag.debug_events_until_date
        if debug_until is not None:
            last_past = self._last_known_past_time
            if debug_until > last_past and debug_until > current_time_millis():
                return True
        return False

    # While a window is open, a flush of any kind is a no-op that behaves exactly as if the batch
    # had been sent and the service had refused it: the buffered events are disposed of, and any
    # context introductions they carried are forgotten so a later payload can introduce those
    # contexts again. Only the network attempt and the serialization work are skipped.
    def _discard_payload_in_cooldown(self):
        payload = self._outbox.get_payload()
        if len(payload.events) == 0 and payload.summary.is_empty():
            return
        # No batch reached the service, so the diagnostic batch-size stat must not report one.
        if self._diagnostic_accumulator:
            self._diagnostic_accumulator.record_events_in_batch(0)
        self._outbox.clear()
        event_count = len(payload.events) + (0 if payload.summary.is_empty() else 1)
        if any(isinstance(e, (IndexEvent, EventInputIdentify)) for e in payload.events):
            self._context_keys.clear()
        remaining_seconds = max(1, math.ceil(self._cooldown.remaining()))
        message = "Discarded %d events: event delivery is cooling down for another %d seconds" % (event_count, remaining_seconds)
        if self._cooldown.take_discard_warning():
            log.warning(message)
        else:
            log.debug(message)

    def _handle_response(self, r, window_token: Optional[WindowToken]):
        """
        Records the outcome of an analytics event delivery: ``r`` is the final response, or ``None``
        if the payload was not delivered.

        Only an outcome that opens a cooldown window makes the processor forget the context keys.
        When a payload is otherwise not delivered (a lost delivery, a 413, or an unexpected failure
        whose window token is stale), the index and identify events it carried are lost and their
        contexts stay known until the periodic context-key flush.
        """
        if r is None:
            # The batch was not delivered, and the delivery schedule must know that: this counts as
            # an ordinary failure, which breaks the consecutive-success streak without opening a
            # cooldown window.
            self._cooldown.record_failure(window_token)
        elif is_unexpected_event_post_failure(r.status):
            self._note_unexpected_failure(window_token)
        elif r.status < 300:
            if self._cooldown.record_success(window_token):
                log.info("Event delivery resumed after cooldown")
            server_date_str = r.headers.get('Date')
            if server_date_str is not None:
                server_date = parsedate(server_date_str)
                if server_date is not None:
                    timestamp = int(timegm(server_date) * 1000)
                    self._last_known_past_time = timestamp
        else:
            self._cooldown.record_failure(window_token)

    def _note_unexpected_failure(self, window_token: Optional[WindowToken]):
        window_seconds = self._cooldown.record_unexpected_failure(window_token)
        if window_seconds > 0:
            # The refused batch's index and identify events were lost with it, so forget every
            # context key.
            self._request_context_keys_flush()
            log.error("Event delivery failed with an unexpected error; event delivery will not be attempted for the next %d seconds" % window_seconds)

    def _request_context_keys_flush(self):
        """
        Asks the main loop to forget every context key, without blocking. Outcomes can arrive on a
        thread other than the main loop's, which owns the context keys.
        """
        try:
            self._inbox_put(EventProcessorMessage('flush_contexts', None))
        except queue.Full:
            self._context_keys_clear_pending.set()
            log.debug("Event processor inbox is full; context keys will be forgotten before the next message is handled instead")

    def _clear_context_keys_if_pending(self):
        """
        Forgets every context key if a request to do so could not be posted to the inbox.
        """
        if self._context_keys_clear_pending.is_set():
            self._context_keys_clear_pending.clear()
            self._context_keys.clear()


def is_unexpected_event_post_failure(status: int) -> bool:
    """
    Returns True if an event post's HTTP status is an unexpected failure. A 413 is not: only that
    payload is dropped.
    """
    return status != 413 and classify_http_status(status) == FailureKind.UNEXPECTED


def check_if_event_post_error_is_recoverable_and_log(error_context: str, status: int, recoverable_message: str) -> bool:
    """
    Logs an unsuccessful response to an event post, and returns True if the post should be retried.
    """
    error_desc = http_error_description(status)
    if status == 413:
        log.warning("Error %s (the payload was too large; it was dropped and not retried): %s" % (error_context, error_desc))
        return False
    if is_unexpected_event_post_failure(status):
        log.error("Error %s (the payload will not be retried): %s" % (error_context, error_desc))
        return False
    log.warning("Error %s (%s): %s" % (error_context, recoverable_message, error_desc))
    return True
