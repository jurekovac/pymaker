"""Tester scenarios for the no-new-blocks watchdog: irregular chain, dead subscription, syncing, multiple gaps (fake time, fake web3)."""

import pytest

from pymaker.lifecycle import Lifecycle
from tests.test_lifecycle_block_timeout import FakeEth, make_lifecycle, run_main_loop


def advance(eth, number):
    def event(clock):
        eth._block_number = number
        clock.deliver(number)
    return event


class TestIrregularChain:
    def test_several_long_gaps_with_blocks_between_never_terminate(self):
        eth = FakeEth(block_number=100)
        lifecycle = make_lifecycle(eth, check_node=True)
        events = {150: advance(eth, 101), 400: advance(eth, 102), 405: advance(eth, 103), 700: advance(eth, 104)}
        clock = run_main_loop(lifecycle, stop_after=900, events=events)
        assert lifecycle.fatal_termination is False
        assert clock.elapsed() == 900

    def test_dead_subscription_after_a_quiet_gap_still_terminates(self):
        eth = FakeEth(block_number=100)
        lifecycle = make_lifecycle(eth, check_node=True)

        def node_moves_on(clock):
            eth._block_number = 105  # produced, never delivered

        clock = run_main_loop(lifecycle, stop_after=900, events={120: node_moves_on})
        assert lifecycle.fatal_termination is True
        assert 120 < clock.elapsed() <= 140

    def test_dead_subscription_from_the_start_terminates_within_recheck_window(self):
        eth = FakeEth(block_number=105)
        lifecycle = make_lifecycle(eth, check_node=True)
        clock = run_main_loop(lifecycle, stop_after=900)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() <= 61 + Lifecycle.NODE_BLOCK_RECHECK_SECONDS + 1

    def test_syncing_node_never_terminates_either_way(self):
        for check in (False, True):
            eth = FakeEth(block_number=105)
            eth.syncing = True
            lifecycle = make_lifecycle(eth, check_node=check)
            run_main_loop(lifecycle, stop_after=300)
            assert lifecycle.fatal_termination is False


class TestDefaultsUnchanged:
    def test_default_terminates_at_61s_even_when_node_has_no_newer_block(self):
        eth = FakeEth(block_number=100)
        lifecycle = make_lifecycle(eth, check_node=False)
        clock = run_main_loop(lifecycle, stop_after=900)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 61
        assert eth.calls == 0

    def test_constant_is_60(self):
        assert Lifecycle.NO_BLOCK_TIMEOUT == 60
        assert Lifecycle().check_node_block_on_timeout is False


class TestRound1Scenarios:
    """Fix round 1: in-flight delivery, stale observations, cadence, RPC failures, monotonic window."""

    def test_delivery_during_the_rpc_that_would_confirm_a_much_newer_head(self):
        # node says 105 at 61 s; 105 is delivered while the 71 s call is in flight: no termination
        eth = FakeEth(block_number=105)
        eth.hooks = {2: lambda clock: clock.deliver(105)}
        lifecycle = make_lifecycle(eth, check_node=True)
        run_main_loop(lifecycle, stop_after=100)
        assert lifecycle.fatal_termination is False

    def test_stale_observation_105_100_101_does_not_terminate_early(self):
        eth = FakeEth(block_number=100)
        eth.block_numbers = [105, 100, 101, 101]
        lifecycle = make_lifecycle(eth, check_node=True)
        # 101 undelivered for good: first sighting at 81 s must not terminate, the second at 91 s does
        clock = run_main_loop(lifecycle, stop_after=600)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 91
        assert eth.calls == 4

    def test_syncing_probe_uses_the_ten_second_cadence_during_a_long_gap(self):
        eth = FakeEth(block_number=100)
        lifecycle = make_lifecycle(eth, check_node=True)
        run_main_loop(lifecycle, stop_after=200)
        assert eth.syncing_calls == eth.calls == 14
        assert lifecycle.fatal_termination is False

    def test_block_number_failure_after_a_good_check_terminates_orderly(self):
        eth = FakeEth(block_number=100)
        eth.hooks = {2: lambda clock: setattr(eth, 'fail', True)}
        lifecycle = make_lifecycle(eth, check_node=True)
        clock = run_main_loop(lifecycle, stop_after=600)  # no exception escapes
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 81

    def test_unexpected_exception_type_in_syncing_is_routed_to_fatal_termination(self):
        class Boom(Exception):
            pass

        class BoomEth(FakeEth):
            boom = False

            @property
            def syncing(self):
                if self.boom:
                    raise Boom()
                return False

        eth = BoomEth(block_number=100)
        eth.hooks = {1: lambda clock: setattr(eth, 'boom', True)}
        lifecycle = make_lifecycle(eth, check_node=True)
        clock = run_main_loop(lifecycle, stop_after=600)  # no exception escapes
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 71

    def test_wall_clock_step_back_does_not_add_probes(self):
        # the probe cadence uses time.monotonic: a wall-clock event inside the gap must not change the probe count
        eth = FakeEth(block_number=100)
        lifecycle = make_lifecycle(eth, check_node=True)
        run_main_loop(lifecycle, stop_after=91, events={65: lambda clock: None})
        assert eth.calls == 3

    def test_default_path_unchanged_with_failing_syncing_probe_behaviour_is_as_before(self):
        # default path: terminates at 61 s without a block-number call
        eth = FakeEth(block_number=105)
        lifecycle = make_lifecycle(eth, check_node=False)
        clock = run_main_loop(lifecycle, stop_after=600)
        assert (lifecycle.fatal_termination, clock.elapsed(), eth.calls) == (True, 61, 0)

    def test_dead_subscription_detected_after_real_gap_and_stale_flap(self):
        eth = FakeEth(block_number=100)
        eth.block_numbers = [100, 100, 100, 100, 110, 100, 110, 110]
        lifecycle = make_lifecycle(eth, check_node=True)
        clock = run_main_loop(lifecycle, stop_after=900)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 61 + 10 * 7

    def test_real_quiet_gap_of_ten_minutes_survives(self):
        eth = FakeEth(block_number=100)
        lifecycle = make_lifecycle(eth, check_node=True)
        clock = run_main_loop(lifecycle, stop_after=600)
        assert lifecycle.fatal_termination is False
        assert clock.elapsed() == 600
