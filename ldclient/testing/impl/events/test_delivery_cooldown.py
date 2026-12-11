import threading

import pytest

from ldclient.impl.events.delivery_cooldown import (
    COOLDOWN_INITIAL_WINDOW_SECONDS,
    COOLDOWN_MAX_WINDOW_SECONDS,
    DeliveryCooldownTracker
)


class FakeClock:
    def __init__(self):
        self._lock = threading.Lock()
        self._now = 100000.0

    def now(self) -> float:
        with self._lock:
            return self._now

    def advance(self, seconds: float):
        with self._lock:
            self._now += seconds


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def tracker(clock):
    return DeliveryCooldownTracker(clock.now)


def fail_past_window(tracker, clock) -> float:
    """Records an unexpected failure, then advances the clock past the window it opened."""
    window = tracker.record_unexpected_failure(tracker.begin_delivery())
    assert window > 0
    clock.advance(window + 1)
    return window


def test_starts_outside_cooldown(tracker):
    assert not tracker.in_cooldown()
    assert tracker.remaining() == 0


def test_window_doubles_per_failed_probe_up_to_ceiling(tracker, clock):
    expected = [5 * 60, 10 * 60, 20 * 60, 40 * 60, 60 * 60, 60 * 60]  # clamped at the ceiling
    for want in expected:
        assert fail_past_window(tracker, clock) == want


def test_in_window_result_from_in_flight_delivery_does_not_lengthen_window(tracker, clock):
    pre_window_token = tracker.begin_delivery()
    assert tracker.record_unexpected_failure(pre_window_token) == COOLDOWN_INITIAL_WINDOW_SECONDS

    # A result arriving while the window is open is from a delivery that was already in flight;
    # its token is stale, so it does not extend the window or advance the doubling sequence.
    clock.advance(60)
    assert tracker.record_unexpected_failure(pre_window_token) == 0
    assert tracker.remaining() == COOLDOWN_INITIAL_WINDOW_SECONDS - 60

    # The next failed probe doubles once, to 10 minutes, not twice.
    clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS - 60 + 1)
    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


def test_resets_after_two_consecutive_successes(tracker, clock):
    fail_past_window(tracker, clock)
    tracker.record_success(tracker.begin_delivery())
    tracker.record_success(tracker.begin_delivery())

    # The retry state has reset, so a new unexpected failure starts over at the initial delay.
    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == COOLDOWN_INITIAL_WINDOW_SECONDS


def test_single_success_does_not_reset(tracker, clock):
    fail_past_window(tracker, clock)
    tracker.record_success(tracker.begin_delivery())

    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


def test_ordinary_failure_breaks_success_streak_without_opening_window(tracker, clock):
    tracker.record_failure(tracker.begin_delivery())
    assert not tracker.in_cooldown()

    fail_past_window(tracker, clock)
    tracker.record_success(tracker.begin_delivery())
    tracker.record_failure(tracker.begin_delivery())  # the two successes around it are not consecutive
    tracker.record_success(tracker.begin_delivery())

    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


def test_remaining_counts_down(tracker, clock):
    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == COOLDOWN_INITIAL_WINDOW_SECONDS

    clock.advance(2 * 60)
    assert tracker.remaining() == COOLDOWN_INITIAL_WINDOW_SECONDS - 2 * 60
    assert tracker.in_cooldown()

    clock.advance(3 * 60 + 1)
    assert tracker.remaining() == 0
    assert not tracker.in_cooldown()


def test_reports_resume_only_on_first_post_window_success(tracker, clock):
    assert not tracker.record_success(tracker.begin_delivery())  # no window has ever opened

    assert tracker.record_unexpected_failure(tracker.begin_delivery()) > 0
    assert not tracker.record_success(tracker.begin_delivery())  # defensive: in-window success changes nothing

    clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS + 1)
    assert tracker.record_success(tracker.begin_delivery())  # the probe ends the window
    assert not tracker.record_success(tracker.begin_delivery())  # only reported once


def test_no_spurious_resume_after_recoverable_failure(tracker, clock):
    fail_past_window(tracker, clock)
    tracker.record_failure(tracker.begin_delivery())  # the probe fails recoverably; the window is over

    # Much later, an ordinary success must not be reported as a cooldown resumption.
    clock.advance(1000 * 60)
    assert not tracker.record_success(tracker.begin_delivery())


def test_boundary_round_siblings_are_stale_after_probe_success(tracker, clock):
    # Window opens; after it elapses, three deliveries are dispatched concurrently in the boundary
    # round, all sharing the same token.
    tracker.record_unexpected_failure(tracker.begin_delivery())
    clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS + 1)
    boundary_token = tracker.begin_delivery()

    # The probe's success ends the round; the sibling success must not combine with it into a
    # reset, and the sibling failure must not open a window (the next round's failure does).
    assert tracker.record_success(boundary_token)
    assert not tracker.record_success(boundary_token)
    assert tracker.record_unexpected_failure(boundary_token) == 0
    assert not tracker.in_cooldown()

    # The retry state was not reset (one credited success, not two), so the next failed delivery
    # opens a doubled window.
    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


def test_boundary_round_siblings_are_stale_after_recoverable_probe_failure(tracker, clock):
    tracker.record_unexpected_failure(tracker.begin_delivery())
    clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS + 1)
    boundary_token = tracker.begin_delivery()

    # The probe fails recoverably, which also ends the boundary round: the two sibling successes
    # are stale and must not combine into a reset.
    tracker.record_failure(boundary_token)
    assert not tracker.record_success(boundary_token)
    assert not tracker.record_success(boundary_token)

    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


def test_stale_ordinary_failure_cannot_cancel_the_next_window(tracker, clock):
    # A delivery is in flight when a concurrent delivery's failure opens the window.
    in_flight = tracker.begin_delivery()
    tracker.record_unexpected_failure(in_flight)
    assert tracker.in_cooldown()

    # The window elapses and a probe is dispatched; then the straggler's recoverable failure lands.
    # It is stale: were it allowed to end the already-elapsed window, it would close the boundary
    # round and stale the probe, so the probe's failure would open no window at all.
    clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS + 1)
    probe = tracker.begin_delivery()
    tracker.record_failure(in_flight)

    assert tracker.record_unexpected_failure(probe) == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS
    assert tracker.in_cooldown()


def test_stale_failure_between_successes_prevents_ladder_reset(tracker, clock):
    # The probe and a sibling are dispatched together in the boundary round; the probe succeeds,
    # staling the sibling, and then the sibling's real failure lands. Success, failure, success:
    # the successes were not consecutive, so the ladder must not reset.
    fail_past_window(tracker, clock)  # one failed probe on the ladder
    boundary_token = tracker.begin_delivery()
    assert tracker.record_success(boundary_token)
    tracker.record_failure(boundary_token)
    tracker.record_success(tracker.begin_delivery())

    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


def test_stale_unexpected_failure_between_successes_prevents_ladder_reset(tracker, clock):
    fail_past_window(tracker, clock)
    boundary_token = tracker.begin_delivery()
    assert tracker.record_success(boundary_token)

    # The stale sibling's unexpected failure breaks the streak but neither opens nor steps.
    assert tracker.record_unexpected_failure(boundary_token) == 0
    assert not tracker.in_cooldown()
    tracker.record_success(tracker.begin_delivery())

    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == 2 * COOLDOWN_INITIAL_WINDOW_SECONDS


def test_ordinary_failure_outside_window_does_not_stale_concurrent_results(tracker):
    # During healthy operation (no window has ever opened), an ordinary failure must not close a
    # boundary round that does not exist: a concurrent unexpected failure in the same round must
    # still open a window.
    round_token = tracker.begin_delivery()
    tracker.record_failure(round_token)
    assert tracker.record_unexpected_failure(round_token) > 0
    assert tracker.in_cooldown()


def test_none_token_is_never_current(tracker, clock):
    # An unstamped payload must never pass for a live delivery, whether or not a window has ever
    # existed.
    assert not tracker.record_success(None)
    tracker.record_unexpected_failure(tracker.begin_delivery())
    clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS + 1)
    assert not tracker.record_success(None)

    # The boundary round is still open for the real probe.
    assert tracker.record_success(tracker.begin_delivery())

    # Unstamped failures are not real delivery outcomes and must not break the streak either.
    tracker.record_success(tracker.begin_delivery())  # second consecutive success; resets the ladder
    tracker.record_failure(None)
    assert tracker.record_unexpected_failure(None) == 0
    # The ladder reset held (two consecutive real successes), undisturbed by the unstamped failures.
    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == COOLDOWN_INITIAL_WINDOW_SECONDS


def test_default_clock_opens_window():
    # Production passes no clock; the default monotonic clock path must work end to end.
    real_time_tracker = DeliveryCooldownTracker()
    assert real_time_tracker.record_unexpected_failure(real_time_tracker.begin_delivery()) == COOLDOWN_INITIAL_WINDOW_SECONDS
    assert real_time_tracker.in_cooldown()
    assert real_time_tracker.remaining() > COOLDOWN_INITIAL_WINDOW_SECONDS - 60


def test_window_boundary_instant_is_outside_cooldown(tracker, clock):
    window = tracker.record_unexpected_failure(tracker.begin_delivery())
    clock.advance(window)
    assert not tracker.in_cooldown()
    assert tracker.remaining() == 0


def test_ladder_is_clamped_at_ceiling_indefinitely(tracker, clock):
    # Runs well past the exponent cap: the window must stay at the ceiling rather than collapse.
    for i in range(70):
        expected = COOLDOWN_INITIAL_WINDOW_SECONDS * (2 ** i) if i < 4 else COOLDOWN_MAX_WINDOW_SECONDS
        window = tracker.record_unexpected_failure(tracker.begin_delivery())
        assert window == expected, "window for failed probe #%d" % (i + 1)
        clock.advance(window + 1)


def test_in_window_outcomes_with_current_token_update_nothing(tracker, clock):
    # No production caller currently presents a current token for an in-window outcome (tokens are
    # issued atomically with the cooldown check), but the tracker's own contract is that no such
    # outcome may move delivery state.
    tracker.record_unexpected_failure(tracker.begin_delivery())
    remaining_before = tracker.remaining()
    in_window_token = tracker.begin_delivery()

    assert not tracker.record_success(in_window_token)
    tracker.record_failure(in_window_token)
    assert tracker.record_unexpected_failure(in_window_token) == 0
    assert tracker.remaining() == remaining_before

    # The state is untouched: the real probe still reports the resumption, and the ladder has
    # stepped exactly once.
    clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS + 1)
    assert tracker.record_success(tracker.begin_delivery())
    tracker.record_success(tracker.begin_delivery())
    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == COOLDOWN_INITIAL_WINDOW_SECONDS


def test_discard_warning_is_taken_once_per_window(tracker, clock):
    tracker.record_unexpected_failure(tracker.begin_delivery())
    assert tracker.take_discard_warning()
    assert not tracker.take_discard_warning()

    # A new window gets its own notice.
    clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS + 1)
    tracker.record_unexpected_failure(tracker.begin_delivery())
    assert tracker.take_discard_warning()
    assert not tracker.take_discard_warning()


def test_in_window_failure_does_not_rearm_the_discard_warning(tracker):
    # An in-window unexpected failure opens no window, so it must not hand the current window a
    # second prominent notice.
    tracker.record_unexpected_failure(tracker.begin_delivery())
    assert tracker.take_discard_warning()
    assert tracker.record_unexpected_failure(tracker.begin_delivery()) == 0
    assert not tracker.take_discard_warning()


def test_window_with_no_discards_still_arms_the_next_windows_warning(tracker, clock):
    tracker.record_unexpected_failure(tracker.begin_delivery())
    # Nothing is flushed during this window, so the notice is never taken.
    clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS + 1)
    tracker.record_unexpected_failure(tracker.begin_delivery())
    assert tracker.take_discard_warning()


def test_gate_issues_token_only_outside_window(tracker, clock):
    assert tracker.begin_delivery_unless_in_cooldown() is not None

    tracker.record_unexpected_failure(tracker.begin_delivery())
    assert tracker.begin_delivery_unless_in_cooldown() is None

    clock.advance(COOLDOWN_INITIAL_WINDOW_SECONDS + 1)
    assert tracker.begin_delivery_unless_in_cooldown() is not None


def test_concurrent_outcomes_step_the_ladder_once(tracker):
    # Outcomes arrive on flush threads in the threaded processor. Many concurrent failures that
    # share one round's token must open exactly one window.
    round_token = tracker.begin_delivery()
    start = threading.Event()
    windows = []
    windows_lock = threading.Lock()

    def report():
        start.wait()
        window = tracker.record_unexpected_failure(round_token)
        with windows_lock:
            windows.append(window)

    threads = [threading.Thread(target=report) for _ in range(20)]
    for t in threads:
        t.start()
    start.set()
    for t in threads:
        t.join()

    assert sorted(windows) == [0] * 19 + [COOLDOWN_INITIAL_WINDOW_SECONDS]
    assert tracker.in_cooldown()
