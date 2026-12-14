"""
Cooldown state for analytics event delivery.
"""

from threading import RLock
from typing import Callable, Optional

from ldclient.impl.util import monotonic_seconds

COOLDOWN_INITIAL_WINDOW_SECONDS = 5 * 60
COOLDOWN_MAX_WINDOW_SECONDS = 60 * 60
COOLDOWN_RESET_THRESHOLD = 2

# Past this many doublings the window is always clamped to the ceiling, so the exponent is capped
# rather than computing ever larger powers of two.
_MAX_WINDOW_DOUBLINGS = 16


class WindowToken:
    """
    Identifies the span between cooldown-window boundaries in which a delivery was dispatched; a
    token stops being current when a window opens or ends. The dispatcher obtains one from
    :meth:`DeliveryCooldownTracker.begin_delivery` when it hands a payload off for delivery and
    presents it with the delivery's outcome; the tracker ignores outcomes whose token is no longer
    current. A ``None`` token is never current, so an unstamped payload cannot pass for a live
    delivery.
    """

    __slots__ = ['_generation']

    def __init__(self, generation: int):
        self._generation = generation


class DeliveryCooldownTracker:
    """
    Decides when analytics event delivery is in a cooldown window after an unexpected failure, so
    that a condition such as an invalid SDK key backs delivery off instead of permanently disabling
    it.

    Every delivery outcome is reported together with the :class:`WindowToken` issued when that
    delivery was dispatched. A token stops being current when a window opens or ends, which confines
    window and ladder movement to actual probes even with concurrent deliveries straddling a window
    boundary. A stale outcome can still do one thing: a failure breaks the consecutive-success
    streak regardless of which round dispatched it, since a real failure makes the successes around
    it non-consecutive. A stale success, by contrast, counts for nothing.

    The windows are not floored at the flush interval: delivery is attempted only when a flush
    occurs (scheduled, manual, or at shutdown), and in-window flushes of any kind make no attempt,
    so a window shorter than the flush interval cannot make the processor try faster while failing
    than while healthy.

    The tracker is pure state: it starts no tasks and does no I/O or logging. In the threaded
    processor, deliveries are dispatched from the main dispatcher thread while their outcomes
    arrive on flush threads, so every method holds the tracker's lock. The lock is re-entrant
    because the methods call one another.
    """

    def __init__(self, time_fn: Optional[Callable[[], float]] = None):
        """
        :param time_fn: the time source, returning monotonic seconds; ``None`` to use the
            monotonic clock. Only tests pass a value.
        """
        self._time_fn = monotonic_seconds if time_fn is None else time_fn
        self._lock = RLock()
        self._attempts = 0
        self._consecutive_successes = 0
        self._window_end: Optional[float] = None
        self._epoch = 0
        self._warned_this_window = False

    def in_cooldown(self) -> bool:
        """
        Returns True if a cooldown window is in effect.
        """
        with self._lock:
            return self._window_end is not None and self._time_fn() < self._window_end

    def begin_delivery(self) -> WindowToken:
        """
        Returns the token that a delivery dispatched now must present with its outcome.
        """
        with self._lock:
            return WindowToken(self._epoch + 1)

    def begin_delivery_unless_in_cooldown(self) -> Optional[WindowToken]:
        """
        Returns the token for a delivery dispatched now, or ``None`` if a cooldown window is in
        effect. The check and the token issue are one atomic step, so a window cannot open in
        between: a delivery either sees the window, or carries a token that the window's opening
        made stale.
        """
        with self._lock:
            return None if self.in_cooldown() else self.begin_delivery()

    def take_discard_warning(self) -> bool:
        """
        Returns True at most once per window, for the caller to make the first discard of each
        window more prominent than the rest. The check-and-set runs under the same lock that opens
        and arms windows.
        """
        with self._lock:
            if self._warned_this_window:
                return False
            self._warned_this_window = True
            return True

    def remaining(self) -> float:
        """
        Returns how much of the current window is left, in seconds, or zero outside a window.
        """
        with self._lock:
            if self._window_end is None:
                return 0
            remaining = self._window_end - self._time_fn()
            return remaining if remaining > 0 else 0

    def record_success(self, window_token: Optional[WindowToken]) -> bool:
        """
        Records a successful delivery. The retry state resets only after
        :data:`COOLDOWN_RESET_THRESHOLD` consecutive successes. Stale outcomes, and outcomes
        arriving while a window is open, update nothing.

        :param window_token: the window token issued when this delivery was dispatched
        :return: True when this success is the probe that ended a window (the first success after
            the window elapsed), so the caller can log the resumption
        """
        with self._lock:
            if not self._is_current(window_token):
                return False
            if self.in_cooldown():
                return False  # defensive: a current token cannot originate inside a window
            resumed = False
            if self._window_end is not None:
                self._window_end = None
                resumed = True
                # The probe ends the window: the tokens previously given out go stale.
                self._epoch += 1
            self._consecutive_successes += 1
            if self._consecutive_successes >= COOLDOWN_RESET_THRESHOLD:
                self._attempts = 0
            return resumed

    def record_failure(self, window_token: Optional[WindowToken]):
        """
        Records a delivery failure that was not unexpected. It breaks the consecutive-success
        streak, even on a stale token, but never opens or lengthens a window. Unstamped outcomes
        update nothing.

        :param window_token: the window token issued when this delivery was dispatched
        """
        with self._lock:
            if window_token is None:
                return  # unstamped: not the outcome of a real delivery
            # A real failure breaks the streak regardless of its era: the reset threshold counts
            # consecutive successful deliveries, and a failure between two successes makes them
            # non-consecutive no matter which round dispatched it.
            self._consecutive_successes = 0
            if not self._is_current(window_token):
                return
            if self.in_cooldown():
                return  # defensive: a current token cannot originate inside a window
            if self._window_end is not None:
                # A probe that fails recoverably still ends the window: clear it so a later success
                # is not misreported as the resumption.
                self._window_end = None
                self._epoch += 1

    def record_unexpected_failure(self, window_token: Optional[WindowToken]) -> float:
        """
        Records a delivery failure classified as unexpected. It opens a window that doubles from
        :data:`COOLDOWN_INITIAL_WINDOW_SECONDS` up to :data:`COOLDOWN_MAX_WINDOW_SECONDS` per failed
        probe. A stale token still breaks the consecutive-success streak but never opens or steps a
        window, so one incident's concurrent failures step the ladder only once. Unstamped outcomes
        update nothing.

        :param window_token: the window token issued when this delivery was dispatched
        :return: the length in seconds of the newly opened window, or zero if no window was opened
        """
        with self._lock:
            if window_token is None:
                return 0  # unstamped: not the outcome of a real delivery
            # See record_failure: a real failure breaks the streak regardless of its era.
            self._consecutive_successes = 0
            if not self._is_current(window_token):
                return 0
            if self.in_cooldown():
                return 0  # defensive: a current token cannot originate inside a window
            self._attempts += 1
            self._epoch += 1
            self._warned_this_window = False
            window = COOLDOWN_MAX_WINDOW_SECONDS
            exponent = self._attempts - 1
            if exponent < _MAX_WINDOW_DOUBLINGS:
                window = min(COOLDOWN_INITIAL_WINDOW_SECONDS * (2 ** exponent), COOLDOWN_MAX_WINDOW_SECONDS)
            self._window_end = self._time_fn() + window
            return window

    def _is_current(self, window_token: Optional[WindowToken]) -> bool:
        return window_token is not None and window_token._generation == self._epoch + 1
