"""Scenarios for the no-new-blocks watchdog: irregular chain, dead subscription, syncing, defaults (fake time, fake web3)."""

from pymaker.lifecycle import Lifecycle
from tests.test_lifecycle_block_timeout import FakeEth, make_lifecycle, run_main_loop


def deliver(number):
    def event(clock):
        clock.deliver(number)
    return event


class TestIrregularChain:
    def test_several_long_gaps_below_the_timeout_never_terminate(self):
        # zkSync-like gaps up to ~128 s with a 180 s timeout
        lifecycle = make_lifecycle(FakeEth(), no_block_timeout=180)
        events = {128: deliver(101), 250: deliver(102), 255: deliver(103), 380: deliver(104), 500: deliver(105)}
        clock = run_main_loop(lifecycle, stop_after=600, events=events)
        assert lifecycle.fatal_termination is False
        assert clock.elapsed() == 600

    def test_same_gaps_terminate_with_the_default(self):
        lifecycle = make_lifecycle(FakeEth())
        clock = run_main_loop(lifecycle, stop_after=600, events={128: deliver(101)})
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 61

    def test_dead_subscription_after_a_quiet_gap_still_terminates(self):
        lifecycle = make_lifecycle(FakeEth(), no_block_timeout=180)
        clock = run_main_loop(lifecycle, stop_after=900, events={120: deliver(101)})
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 120 + 181

    def test_syncing_node_never_terminates_with_any_timeout(self):
        for timeout in (None, 180):
            eth = FakeEth()
            eth.syncing = True
            lifecycle = make_lifecycle(eth, no_block_timeout=timeout)
            run_main_loop(lifecycle, stop_after=300)
            assert lifecycle.fatal_termination is False


class TestDefaultsUnchanged:
    def test_default_terminates_at_61s_without_asking_the_block_number(self):
        eth = FakeEth()
        lifecycle = make_lifecycle(eth)
        clock = run_main_loop(lifecycle, stop_after=900)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 61
        assert eth.calls == 0

    def test_default_asks_syncing_every_loop_second_as_before(self):
        eth = FakeEth()
        eth.syncing = True
        lifecycle = make_lifecycle(eth)
        run_main_loop(lifecycle, stop_after=70)
        assert eth.syncing_calls == 9  # 61 ... 69 s
        assert Lifecycle.NO_BLOCK_TIMEOUT == 60
