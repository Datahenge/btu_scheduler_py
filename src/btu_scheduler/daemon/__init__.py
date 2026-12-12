"""btu_scheduler/daemon/__init__.py"""

import asyncio
import time
import threading

import structlog

from btu_scheduler.lib.config import bootstrap_scheduler
from btu_scheduler.lib.diagnostics import FrappeUnreachable, diagnose_redis, diagnose_sql, verify_frappe_identity
from btu_scheduler.lib.scheduler import queue_full_refill

log = structlog.get_logger(__name__)


async def _wait_for_shutdown(shutdown_event: threading.Event) -> None:
	"""Block until SIGTERM/SIGINT sets the bootstrap shutdown event."""
	loop = asyncio.get_running_loop()
	await loop.run_in_executor(None, shutdown_event.wait)


STARTUP_RETRY_SECONDS = 5


def _monotonic() -> float:
	"""time.monotonic(), behind a name tests can patch without affecting asyncio's own clock."""
	return time.monotonic()


async def check_frappe_site(settings) -> None:
	"""
	Confirm, at startup, which Frappe site the scheduler reached; wait while the web server isn't up.

	The scheduler often starts at the same moment as the bench (for example, both under
	`bench start`), before the web server is listening. So an unreachable web server is retried every
	STARTUP_RETRY_SECONDS, for up to BTU_SCHEDULER_STARTUP_WAIT_SECS.

	What happens when the check fails depends on the mode:

	- **webserver mode** stops (exit 1): it reads Schedules and commands through the web server, so it
	  can do nothing without it.
	- **direct mode** logs an error and carries on: it reads Schedules from the database, and each
	  attempt to queue a Task logs its own error until the problem is fixed. Stopping would gain
	  nothing, and under honcho (`bench start`, with the scheduler in the Procfile) it would stop
	  the whole bench.
	"""
	deadline = _monotonic() + max(0, settings.startup_wait_secs)
	shutdown_event = getattr(settings, "shutdown_event", None)
	announced_wait = False
	while True:
		if shutdown_event is not None and shutdown_event.is_set():
			log.info("Shutdown requested during the startup site check.")
			raise SystemExit(0)
		try:
			verify_frappe_identity()
			return
		except FrappeUnreachable as ex:
			if _monotonic() >= deadline:
				if settings.connectivity_mode == "direct":
					log.warning(
						"The Frappe web server is still unreachable; continuing in direct mode. "
						"Tasks can't be queued until it answers.",
						waited_seconds=settings.startup_wait_secs,
						error=str(ex),
					)
					return
				log.error(f"Frappe site check failed: {ex}")
				raise SystemExit(1) from ex  # non-zero, so a supervisor restarts the daemon
			if not announced_wait:
				log.info(
					"Waiting for the Frappe web server.",
					up_to_seconds=settings.startup_wait_secs,
					error=str(ex),
				)
				announced_wait = True
			# Sleep a second at a time, so a stop request (SIGTERM, SIGINT) isn't kept waiting.
			for _second in range(STARTUP_RETRY_SECONDS):
				if shutdown_event is not None and shutdown_event.is_set():
					break
				await asyncio.sleep(1)
		except Exception as ex:
			if settings.connectivity_mode == "direct":
				log.error(
					f"Frappe site check failed: {ex} Continuing in direct mode, but Tasks can't be "
					"queued until this is fixed."
				)
				return
			log.error(f"Frappe site check failed: {ex}")
			raise SystemExit(1) from ex  # non-zero, so a supervisor restarts the daemon


async def main():
	"""
	Main coroutine for the daemon.
	"""
	# NOTE : To start daemon call 'asyncio.run(main()'
	from .coroutines import (
		internal_queue_consumer,
		internal_queue_producer,
		redis_command_listener,
		review_next_execution_times,
		webserver_command_poller,
	)

	settings, _bootstrap_log = bootstrap_scheduler(handle_signals=True)
	log.debug("Initialized configuration in Main Thread.", connectivity_mode=settings.connectivity_mode)

	if settings.connectivity_mode == "direct":
		# Make sure Redis and SQL are available.
		try:
			diagnose_redis()  # Synchronous function.
		except Exception as ex:
			log.error(f"Unable to connect to Frappe Redis queue: {ex}")
			raise SystemExit(1) from ex  # non-zero, so a supervisor restarts the daemon
		await diagnose_sql(quiet=True)
		command_listener = redis_command_listener
	else:
		# webserver mode: no direct SQL/Redis access. The site check below also proves the web
		# server is reachable.
		command_listener = webserver_command_poller

	# Both modes fire Tasks through the Frappe web server: confirm it's the right site, and say so.
	await check_frappe_site(settings)

	internal_queue = asyncio.Queue()

	log.info("BTU Scheduler daemon starting", company="Datahenge LLC")
	log.info("Scheduler enqueues due BTU Task Schedules in Python RQ.")
	log.info("Full refresh interval configured.", seconds=settings.full_refresh_internal_secs)

	# Immediately on startup, Scheduler daemon should populate its internal queue with all BTU Task Schedule identifiers.
	_ = await queue_full_refill(internal_queue)

	tasks = [
		asyncio.create_task(internal_queue_consumer(internal_queue), name="Internal Queue - Consumer"),
		asyncio.create_task(internal_queue_producer(internal_queue), name="Internal Queue - Producer"),
		asyncio.create_task(review_next_execution_times(internal_queue), name="Review Next Execution Times"),
		asyncio.create_task(command_listener(internal_queue), name="Scheduler Command Listener"),
	]
	shutdown_task = asyncio.create_task(_wait_for_shutdown(settings.shutdown_event), name="Shutdown Watcher")

	try:
		done, _pending = await asyncio.wait(
			[*tasks, shutdown_task],
			return_when=asyncio.FIRST_COMPLETED,
		)

		for task in done:
			if task is shutdown_task:
				log.info("BTU Scheduler daemon shutting down")
				continue
			if not task.cancelled() and (exc := task.exception()) is not None:
				raise exc
	finally:
		for task in (*tasks, shutdown_task):
			task.cancel()
		await asyncio.gather(*tasks, shutdown_task, return_exceptions=True)

	log.info("BTU Scheduler daemon stopped")
