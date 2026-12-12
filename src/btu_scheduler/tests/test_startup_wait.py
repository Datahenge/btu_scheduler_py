"""At startup the scheduler waits for an unreachable Frappe web server, instead of exiting at once.

Under `bench start` the scheduler starts at the same moment as the web server; exiting then stops the
whole bench (honcho stops every process when one exits).
"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from btu_scheduler import daemon
from btu_scheduler.lib.diagnostics import FrappeUnreachable


def _settings(mode="direct", wait=120):
	return SimpleNamespace(connectivity_mode=mode, startup_wait_secs=wait)


def _run(settings, outcomes, clock=None):
	"""Run check_frappe_site; `outcomes` is what each verify_frappe_identity() call does in turn."""
	calls = iter(outcomes)

	def verify():
		outcome = next(calls)
		if isinstance(outcome, Exception):
			raise outcome
		return outcome

	ticks = iter(clock or range(0, 10_000, 5))
	with (
		patch.object(daemon, "verify_frappe_identity", side_effect=verify) as verify_mock,
		patch.object(daemon.asyncio, "sleep", AsyncMock()) as sleep,
		patch.object(daemon, "_monotonic", side_effect=lambda: next(ticks)),
	):
		asyncio.run(daemon.check_frappe_site(settings))
	return verify_mock, sleep


def test_reachable_at_once():
	verify, sleep = _run(_settings(), [{"site": "x"}])
	assert verify.call_count == 1
	sleep.assert_not_called()


def test_waits_until_the_web_server_answers():
	# The LS bench case: the web server isn't listening yet when the scheduler starts.
	unreachable = FrappeUnreachable("connection refused")
	verify, sleep = _run(_settings(), [unreachable, unreachable, {"site": "x"}])
	assert verify.call_count == 3
	assert sleep.await_count == 2 * daemon.STARTUP_RETRY_SECONDS  # one-second naps


def test_direct_mode_carries_on_when_the_wait_ends():
	unreachable = FrappeUnreachable("connection refused")
	# clock: start at 0, deadline 10; checks at 5 (retry) and 15 (past the deadline)
	verify, _ = _run(_settings("direct", wait=10), [unreachable, unreachable], clock=[0, 5, 15])
	assert verify.call_count == 2


def test_webserver_mode_stops_when_the_wait_ends():
	unreachable = FrappeUnreachable("connection refused")
	with pytest.raises(SystemExit):
		_run(_settings("webserver", wait=10), [unreachable, unreachable], clock=[0, 5, 15])


def test_definite_answer_stops_webserver_mode_at_once():
	# Wrong site, 401, 403: no point waiting, and webserver mode can do nothing without the site.
	with pytest.raises(SystemExit):
		_run(_settings("webserver"), [OSError("Frappe rejected the scheduler's API token (401).")])


def test_definite_answer_logs_but_direct_mode_carries_on():
	# Direct mode reads Schedules from the database; exiting would stop a whole `bench start`.
	with patch.object(daemon, "log") as log:
		verify, _ = _run(_settings("direct"), [OSError("Frappe rejected the scheduler's API token (401).")])
	assert verify.call_count == 1
	log.error.assert_called_once()
	assert "401" in log.error.call_args.args[0]


def test_zero_wait_checks_once():
	verify, _ = _run(_settings("direct", wait=0), [FrappeUnreachable("refused")], clock=[0, 0])
	assert verify.call_count == 1


def test_stop_request_during_the_wait_exits_cleanly():
	import threading

	stop = threading.Event()
	settings = _settings()
	settings.shutdown_event = stop
	unreachable = FrappeUnreachable("connection refused")

	def verify():
		stop.set()  # SIGTERM arrives while the web server is still down
		raise unreachable

	with (
		patch.object(daemon, "verify_frappe_identity", side_effect=verify) as verify_mock,
		patch.object(daemon.asyncio, "sleep", AsyncMock()),
		patch.object(daemon, "_monotonic", side_effect=iter(range(0, 1000, 1))),
		pytest.raises(SystemExit) as exited,
	):
		asyncio.run(daemon.check_frappe_site(settings))
	assert exited.value.code == 0
	assert verify_mock.call_count == 1
