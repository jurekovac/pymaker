# This file is part of Maker Keeper Framework.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.

"""Offline tests for the no-new-blocks watchdog and its `no_block_timeout` (fake time, fake web3, no node)."""

import datetime
import logging
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import pytz

from pymaker.lifecycle import Lifecycle


START = datetime.datetime(2026, 12, 6, 12, 0, 0, tzinfo=pytz.UTC)


class FakeEth:
    """Fake `web3.eth`: counts `syncing` and `block_number` calls."""

    def __init__(self, block_number=100):
        self._syncing = False
        self._block_number = block_number
        self.calls = 0
        self.syncing_calls = 0

    @property
    def syncing(self):
        self.syncing_calls += 1
        return self._syncing

    @syncing.setter
    def syncing(self, value):
        self._syncing = value

    @property
    def block_number(self):
        self.calls += 1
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


def make_lifecycle(eth: FakeEth, no_block_timeout=None, last_block=100) -> Lifecycle:
    if no_block_timeout is None:
        lifecycle = Lifecycle(SimpleNamespace(eth=eth))
    else:
        lifecycle = Lifecycle(SimpleNamespace(eth=eth), no_block_timeout=no_block_timeout)
    lifecycle._last_subscribed_block_number = last_block
    return lifecycle


class TestBlockTimeout:
    def test_default_is_60(self):
        assert Lifecycle.NO_BLOCK_TIMEOUT == 60
        assert Lifecycle().no_block_timeout == 60
        assert Lifecycle(no_block_timeout=None).no_block_timeout == 60

    def test_default_terminates_after_60_seconds_with_the_old_message(self, caplog):
        eth = FakeEth()
        lifecycle = make_lifecycle(eth)
        with caplog.at_level(logging.CRITICAL):
            clock = run_main_loop(lifecycle, stop_after=600)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 61
        assert eth.calls == 0
        assert "Lifecycle: No new blocks received for 60 seconds, the keeper will terminate" in caplog.messages

    def test_custom_timeout_survives_a_150_second_gap(self):
        eth = FakeEth()
        lifecycle = make_lifecycle(eth, no_block_timeout=180)
        events = {150: lambda clock: clock.deliver(101), 300: lambda clock: clock.deliver(102)}
        clock = run_main_loop(lifecycle, stop_after=400, events=events)
        assert lifecycle.fatal_termination is False
        assert clock.elapsed() == 400

    def test_custom_timeout_terminates_after_180_seconds(self, caplog):
        eth = FakeEth()
        lifecycle = make_lifecycle(eth, no_block_timeout=180)
        with caplog.at_level(logging.CRITICAL):
            clock = run_main_loop(lifecycle, stop_after=900)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 181
        assert "Lifecycle: No new blocks received for 180 seconds, the keeper will terminate" in caplog.messages

    def test_float_timeout(self, caplog):
        lifecycle = make_lifecycle(FakeEth(), no_block_timeout=90.5)
        with caplog.at_level(logging.CRITICAL):
            clock = run_main_loop(lifecycle, stop_after=900)
        assert clock.elapsed() == 91
        assert "Lifecycle: No new blocks received for 90.5 seconds, the keeper will terminate" in caplog.messages

    def test_dead_subscription_after_blocks_is_detected_at_the_configured_timeout(self):
        # blocks delivered until 100 s, then the subscription goes silent
        lifecycle = make_lifecycle(FakeEth(), no_block_timeout=180)
        events = {50: lambda clock: clock.deliver(101), 100: lambda clock: clock.deliver(102)}
        clock = run_main_loop(lifecycle, stop_after=900, events=events)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 281

    def test_syncing_node_does_not_terminate(self):
        eth = FakeEth()
        eth.syncing = True
        lifecycle = make_lifecycle(eth, no_block_timeout=180)
        clock = run_main_loop(lifecycle, stop_after=300)
        assert lifecycle.fatal_termination is False
        assert clock.elapsed() == 300
        # asked every loop second after the timeout, as before: 181 ... 299 s
        assert eth.syncing_calls == 119

    def test_skip_syncing_check_terminates_without_probe(self):
        eth = FakeEth()
        eth.syncing = True
        lifecycle = make_lifecycle(eth, no_block_timeout=120)
        lifecycle.skip_syncing_check = True
        clock = run_main_loop(lifecycle, stop_after=600)
        assert lifecycle.fatal_termination is True
        assert clock.elapsed() == 121
        assert eth.syncing_calls == 0

    @pytest.mark.parametrize('value', [0, -5, True, False, '180', float('nan')])
    def test_invalid_timeout_raises(self, value):
        with pytest.raises(ValueError):
            Lifecycle(no_block_timeout=value)
