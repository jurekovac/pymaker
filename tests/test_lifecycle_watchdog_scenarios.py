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
