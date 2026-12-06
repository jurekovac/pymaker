# This file is part of Maker Keeper Framework.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.

"""Offline tests for the no-new-blocks watchdog and `check_node_block_on_timeout` (fake time, fake web3, no node)."""

import datetime
from types import SimpleNamespace
from unittest.mock import patch

import pytz

from pymaker.lifecycle import Lifecycle


START = datetime.datetime(2026, 12, 6, 12, 0, 0, tzinfo=pytz.UTC)


class FakeEth:
    def __init__(self, block_number=100, fail=False):
        self.syncing = False
        self._block_number = block_number
        self.fail = fail
        self.calls = 0

    @property
    def block_number(self):
        self.calls += 1
        if self.fail:
            raise ConnectionError("node down")
        return self._block_number


class FakeClock:
    """Replaces `datetime` in pymaker.lifecycle; `sleep` advances it and runs scripted events."""

    def __init__(self, lifecycle: Lifecycle, stop_after: float):
        self.now = START
        self.lifecycle = lifecycle
        self.stop_after = stop_after
        self.events = {}
        clock = self

        class FakeDateTime:
            @staticmethod
            def now(tz=None):
                return clock.now

        self.module = SimpleNamespace(datetime=FakeDateTime)

    def elapsed(self) -> float:
        return (self.now - START).total_seconds()

    def sleep(self, seconds):
        self.now += datetime.timedelta(seconds=seconds)
        event = self.events.pop(int(self.elapsed()), None)
        if event is not None:
            event(self)
        if self.elapsed() >= self.stop_after:
            self.lifecycle.terminated_externally = True

    def deliver(self, block_number: int):
        self.lifecycle._last_block_time = self.now
        self.lifecycle._last_subscribed_block_number = block_number


def run_main_loop(lifecycle: Lifecycle, stop_after: float, events=None) -> FakeClock:
    clock = FakeClock(lifecycle, stop_after)
    clock.events = dict(events or {})
    lifecycle._last_block_time = START
    with patch('pymaker.lifecycle.datetime', clock.module), \
            patch('pymaker.lifecycle.time.sleep', clock.sleep), \
            patch('pymaker.lifecycle.any_filter_thread_present', return_value=True), \
            patch('pymaker.lifecycle.all_filter_threads_alive', return_value=True):
        lifecycle._main_loop()
    return clock


def make_lifecycle(eth: FakeEth, check_node: bool, last_block=100) -> Lifecycle:
    lifecycle = Lifecycle(SimpleNamespace(eth=eth), check_node_block_on_timeout=check_node)
    lifecycle._last_subscribed_block_number = last_block
    return lifecycle


class TestBlockTimeout:
    def test_default_is_off(self):
        assert Lifecycle().check_node_block_on_timeout is False

    def test_default_terminates_after_60_seconds_without_asking_the_node(self):
        eth = FakeEth(block_number=100)
        lifecycle = make_lifecycle(eth, check_node=False)
        clock = run_main_loop(lifecycle, stop_after=600)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 61
        assert eth.calls == 0

    def test_real_gap_does_not_terminate(self):
        eth = FakeEth(block_number=100)
        lifecycle = make_lifecycle(eth, check_node=True)
        clock = run_main_loop(lifecycle, stop_after=200)
        assert lifecycle.fatal_termination is False
        assert lifecycle.terminated_externally is True
        assert clock.elapsed() == 200
        # checks from 61 s, every NODE_BLOCK_RECHECK_SECONDS (not every loop spin): 61, 71, ..., 191
        assert eth.calls == 14

    def test_real_gap_then_next_block_keeps_running(self):
        eth = FakeEth(block_number=100)
        lifecycle = make_lifecycle(eth, check_node=True)
        run_main_loop(lifecycle, stop_after=100, events={83: lambda clock: (setattr(eth, '_block_number', 101), clock.deliver(101))})
        assert lifecycle.fatal_termination is False
        assert lifecycle._last_subscribed_block_number == 101

    def test_undelivered_newer_block_terminates_after_one_recheck(self):
        eth = FakeEth(block_number=101)
        lifecycle = make_lifecycle(eth, check_node=True)
        clock = run_main_loop(lifecycle, stop_after=600)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 71
        assert eth.calls == 2

    def test_newer_block_delivered_before_the_recheck_does_not_terminate(self):
        eth = FakeEth(block_number=101)
        lifecycle = make_lifecycle(eth, check_node=True)
        run_main_loop(lifecycle, stop_after=100, events={62: lambda clock: clock.deliver(101)})
        assert lifecycle.fatal_termination is False

    def test_node_call_failure_terminates_as_before(self):
        eth = FakeEth(fail=True)
        lifecycle = make_lifecycle(eth, check_node=True)
        clock = run_main_loop(lifecycle, stop_after=600)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 61

    def test_no_delivered_block_number_terminates_as_before(self):
        eth = FakeEth(block_number=100)
        lifecycle = make_lifecycle(eth, check_node=True, last_block=None)
        clock = run_main_loop(lifecycle, stop_after=600)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 61
        assert eth.calls == 0

    def test_new_gap_resets_the_pending_newer_block(self):
        eth = FakeEth(block_number=101)
        lifecycle = make_lifecycle(eth, check_node=True)
        lifecycle._last_block_time = START
        lifecycle._node_check_gap_start = START
        lifecycle._node_check_time = START
        lifecycle._node_undelivered_block = 101
        # a block arrived after that check: the next timeout starts a new gap and only remembers the newer block
        lifecycle._last_block_time = START + datetime.timedelta(seconds=5)
        lifecycle._last_subscribed_block_number = 101
        eth._block_number = 102
        assert lifecycle._node_has_undelivered_block() is False
        assert lifecycle._node_undelivered_block == 102

