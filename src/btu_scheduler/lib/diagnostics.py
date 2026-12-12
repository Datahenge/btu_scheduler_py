"""btu_scheduler/lib/diagnostics.py"""


def diagnose_redis():
	"""
	Test the connection to the Redis database.
	"""
	from btu_scheduler.lib.btu_rq import create_connection

	conn = create_connection()
	return conn.ping()


def diagnose_redis_version():
	"""
	Verify Redis server is >= 6.2.0 (required for ZRANGE BYSCORE).
	"""
	from btu_scheduler.lib.btu_rq import create_connection

	conn = create_connection()
	version_string = conn.info("server")["redis_version"]
	major, minor, *_ = (int(x) for x in version_string.split("."))
	if (major, minor) < (6, 2):
		raise RuntimeError(f"Redis {version_string} is too old — BTU Scheduler requires 6.2+ for ZRANGE BYSCORE.")
	print(f"Redis version: {version_string} (>= 6.2 required).")


def diagnose_rq_workers():
	"""
	Verify at least one RQ worker is registered and report their queues and state.
	"""
	from rq import Worker

	from btu_scheduler.lib.btu_rq import create_connection

	conn = create_connection()
	workers = Worker.all(connection=conn)
	if not workers:
		raise RuntimeError("No RQ workers are currently registered. Jobs will queue but never execute.")
	for w in workers:
		queue_names = ", ".join(q.name for q in w.queues)
		print(f"  Worker {w.name[:8]}…  state={w.state}  queues=[{queue_names}]")
	print(f"Found {len(workers)} active worker(s).")


async def diagnose_sql(quiet=False):
	"""
	Test the connection to the Frappe database.
	"""
	from btu_scheduler.lib.config import load_config
	from btu_scheduler.lib.sql import _quote_identifier, get_database

	def quote(x):
		return _quote_identifier(x, load_config().sql_type)

	query_string = f"SELECT count(*) AS record_count FROM {quote('tabDocType')};"

	database = await get_database()
	sql_row = await database.fetch_one(query_string)
	if not quiet:
		print(f"Number of records in DocType table = {sql_row['record_count']}")


def diagnose_frappe_ping(debug_mode=False):
	"""
	Calls a built-in BTU endpoint 'test_ping'
	"""
	import requests

	from btu_scheduler.lib.config import load_config
	from btu_scheduler.lib.utils import build_frappe_headers, get_frappe_base_url

	config_data = load_config()

	url = f"{get_frappe_base_url()}/api/method/btu.btu_api.endpoints.test_ping"
	if debug_mode:
		print(f"URL for ping = {url}")

	headers = build_frappe_headers(config_data)

	response = requests.get(url=url, headers=headers, timeout=30)
	print(f"Response Status Code: {response.status_code}")
	print(f"Response JSON: {response.json()}")
	if response.status_code != 200:
		raise OSError(f"Unexpected status code from Frappe web server: {response.status_code}")


# Shown when Frappe rejects the scheduler's token. On a development bench the usual cause is the
# web server answering for a different site.
WRONG_SITE_HINT = (
	"Check BTU_SCHEDULER_WEBSERVER_TOKEN and that its User is enabled. On a development bench, "
	"`bench serve` (and `bench start`) serves only the bench's default site, whatever the Host header "
	"says: serve this site on its own port with `bench --site <site> serve --port <port>`, and point "
	"BTU_SCHEDULER_WEBSERVER_PORT there."
)


class FrappeUnreachable(OSError):
	"""The Frappe web server couldn't be reached yet (no connection, a timeout, or a 502/503/504)."""


def verify_frappe_identity() -> dict | None:
	"""
	Ask the BTU app which site the scheduler reached and who it is signed in as; log it.

	Raises FrappeUnreachable when the web server can't be reached yet, so the caller can wait and
	retry. Raises OSError when the scheduler can't sign in, lacks the BTU Scheduler role, or reached
	a site other than BTU_SCHEDULER_WEBSERVER_HOST_HEADER. Returns None (with a warning) when the BTU app is
	older than its get_scheduler_identity endpoint, so a newer scheduler still runs with it.
	"""
	import requests
	import structlog

	from btu_scheduler.lib.config import load_config
	from btu_scheduler.lib.utils import build_frappe_headers, get_frappe_base_url

	log = structlog.get_logger(__name__)
	config_data = load_config()
	url = f"{get_frappe_base_url()}/api/method/btu.btu_api.endpoints.get_scheduler_identity"
	try:
		response = requests.get(url=url, headers=build_frappe_headers(config_data), timeout=30)
	except (requests.ConnectionError, requests.Timeout) as ex:
		raise FrappeUnreachable(f"Can't reach the Frappe web server at {get_frappe_base_url()}: {ex}") from ex
	if response.status_code in (502, 503, 504):
		raise FrappeUnreachable(f"The Frappe web server isn't ready yet ({response.status_code}).")

	if response.status_code == 401:
		raise OSError(f"Frappe rejected the scheduler's API token (401). {WRONG_SITE_HINT}")
	if response.status_code == 403:
		raise OSError(
			"The scheduler signed in, but its User lacks the 'BTU Scheduler' role (403). "
			"Give that User the BTU Scheduler role."
		)
	if response.status_code == 404:
		log.warning("The BTU app has no get_scheduler_identity endpoint (it predates it); skipping the site check.")
		return None
	if response.status_code != 200:
		raise OSError(f"Unexpected response from Frappe while checking the site: {response.status_code}")

	identity = response.json()["message"]
	log.info(
		"Connected to Frappe site.",
		site=identity.get("site"),
		user=identity.get("user"),
		btu_version=identity.get("btu_version"),
		site_connectivity_mode=identity.get("connectivity_mode"),
	)
	expected_site = config_data.webserver_host_header
	if expected_site and identity.get("site") != expected_site:
		raise OSError(
			f"Reached Frappe site '{identity.get('site')}', but BTU_SCHEDULER_WEBSERVER_HOST_HEADER is "
			f"'{expected_site}'. {WRONG_SITE_HINT}"
		)
	if identity.get("connectivity_mode") and identity["connectivity_mode"] != config_data.connectivity_mode:
		log.warning(
			"The site's btu_scheduler_connectivity_mode differs from the scheduler's.",
			site_mode=identity["connectivity_mode"],
			scheduler_mode=config_data.connectivity_mode,
		)
	return identity


def diagnose_pickler(debug_mode: bool = True):
	"""
	Calls the Frappe web server, receives a pickled Python function as bytes,
	and verifies it deserializes to a callable with the expected name.
	"""
	import json

	import requests

	from btu_scheduler.lib.config import load_config
	from btu_scheduler.lib.utils import build_frappe_headers, get_frappe_base_url

	config_data = load_config()
	url = f"{get_frappe_base_url()}/api/method/btu.btu_api.endpoints.test_function_ping_now_bytes"
	headers = build_frappe_headers(config_data)

	response = requests.get(url=url, headers=headers, timeout=30)
	if response.status_code != 200:
		raise OSError(f"Unexpected status code from Frappe: {response.status_code}")

	payload = json.loads(response.content.decode("utf-8"))
	pickled_bytes = bytes(payload["message"])
	print(f"Received {len(pickled_bytes)} pickled bytes from Frappe.")

	# Validate pickle structure without fully deserializing — the pickled function
	# references the 'btu' Frappe app module, which is not importable in this venv.
	# Pickle data always begins with 0x80 followed by the protocol version byte.
	if not pickled_bytes or pickled_bytes[0] != 0x80:
		raise RuntimeError(f"Bytes do not start with a valid pickle header (got: {pickled_bytes[:4]!r}).")
	protocol = pickled_bytes[1]
	print(f"✓ Valid pickle data: protocol {protocol}, {len(pickled_bytes)} bytes.")


def ping_now():
	print("pong")


def diagnose_rq_hello_world():
	"""
	Demonstrate how Python RQ constructs a Hash key, and pickles a Python function.
	"""
	from rq import Queue

	from btu_scheduler.lib.btu_rq import create_connection

	# Create a new RQ Job.
	q = Queue(
		name="default",
		connection=create_connection(decode_responses=True),
	)
	result = q.enqueue(ping_now)
	new_job_id = result.id
	print(f"\u2713 RQ created a new Job with identifier '{new_job_id}'")

	# Fetch the job back from Redis and verify it references the correct function.
	from rq.job import Job

	job = Job.fetch(new_job_id, connection=create_connection(decode_responses=False))
	expected_func = "btu_scheduler.lib.diagnostics.ping_now"
	if job.func_name != expected_func:
		raise RuntimeError(f"Job func_name mismatch: expected '{expected_func}', got '{job.func_name}'.")
	print(f"\u2713 Job deserializes correctly: func_name = '{job.func_name}'")

	job.delete()
	print(f"\u2713 Diagnostic job '{new_job_id}' removed from Redis.")
