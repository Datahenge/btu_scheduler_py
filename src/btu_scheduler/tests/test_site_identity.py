"""At startup the scheduler confirms which Frappe site it reached, and stops if it's the wrong one."""

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from btu_scheduler.lib import diagnostics


def _config(host_header="btu-test.localhost", mode="webserver"):
	return SimpleNamespace(webserver_host_header=host_header, connectivity_mode=mode)


def _response(status, message=None):
	return SimpleNamespace(status_code=status, json=lambda: {"message": message})


def _verify(response, config=None):
	with (
		patch("btu_scheduler.lib.config.load_config", return_value=config or _config()),
		patch("btu_scheduler.lib.utils.build_frappe_headers", return_value={}),
		patch("btu_scheduler.lib.utils.get_frappe_base_url", return_value="http://127.0.0.1:8002"),
		patch("requests.get", return_value=response) as get,
	):
		result = diagnostics.verify_frappe_identity()
	assert get.call_args.kwargs["url"].endswith("btu.btu_api.endpoints.get_scheduler_identity")
	return result


IDENTITY = {
	"site": "btu-test.localhost",
	"user": "btu-scheduler@example.com",
	"btu_version": "16.1.0",
	"connectivity_mode": "webserver",
}


def test_right_site_returns_identity():
	assert _verify(_response(200, IDENTITY)) == IDENTITY


def test_wrong_site_stops_with_hint():
	with pytest.raises(OSError, match="v16_demo1.*bench --site"):
		_verify(_response(200, IDENTITY | {"site": "v16_demo1"}))


def test_no_host_header_means_no_site_comparison():
	assert _verify(_response(200, IDENTITY | {"site": "anything"}), _config(host_header=None))["site"] == "anything"


def test_401_explains_the_development_server_trap():
	with pytest.raises(OSError, match="401.*bench serve"):
		_verify(_response(401))


def test_403_names_the_missing_role():
	with pytest.raises(OSError, match="BTU Scheduler"):
		_verify(_response(403))


def test_older_btu_app_without_endpoint_is_allowed():
	assert _verify(_response(404)) is None


def test_connection_refused_is_unreachable():
	import requests

	with (
		patch("btu_scheduler.lib.config.load_config", return_value=_config()),
		patch("btu_scheduler.lib.utils.build_frappe_headers", return_value={}),
		patch("btu_scheduler.lib.utils.get_frappe_base_url", return_value="http://127.0.0.1:8002"),
		patch("requests.get", side_effect=requests.ConnectionError("refused")),
		pytest.raises(diagnostics.FrappeUnreachable),
	):
		diagnostics.verify_frappe_identity()


def test_502_is_unreachable():
	with pytest.raises(diagnostics.FrappeUnreachable):
		_verify(_response(502))


def test_mode_mismatch_warns_but_runs():
	result = _verify(_response(200, IDENTITY | {"connectivity_mode": "direct"}))
	assert result["connectivity_mode"] == "direct"
