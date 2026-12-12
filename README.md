# BTU Scheduler

The scheduler service for [Background Tasks Unleashed (BTU)](https://github.com/Datahenge/btu). It runs
all the time beside a Frappe site, watches the clock, and tells the BTU app when each Schedule is due.
Frappe's RQ workers run the Tasks; the scheduler never runs your code.

**Documentation: [btu.datahenge.com](https://btu.datahenge.com/)**, including the full
[configuration reference](https://btu.datahenge.com/scheduler/configuration/).

This `version-16` branch pairs with BTU's `version-16` branch (Frappe v16). For Frappe v15, use the
`version-15` branch of both repositories.

## Two connectivity modes

Set `BTU_SCHEDULER_CONNECTIVITY_MODE`:

| | `webserver` | `direct` (the default) |
|---|---|---|
| Talks to | the Frappe web server only, over HTTP | the site's database and Redis, plus the web server |
| Needs | an API key for a User with the **BTU Scheduler** role | that, plus database and Redis credentials |
| Good for | Docker, or any time it shouldn't hold database credentials | a scheduler running beside the bench |
| Extra requirements | none | MariaDB or PostgreSQL drivers (`.[direct]`), and Redis 6.2 or newer |

In webserver mode, also set the site's `btu_scheduler_connectivity_mode` to `webserver`
(`bench --site <site> set-config btu_scheduler_connectivity_mode webserver`).

At startup, in either mode, the scheduler logs which Frappe site it reached and the User it signed
in as. It stops if that isn't the site in `BTU_SCHEDULER_WEBSERVER_HOST_HEADER`, and explains a
rejected token (401), including the usual cause on a development bench: `bench serve` serves only
the bench's default site.

## Install

Python 3.11 or newer.

**On a server**, the install script sets up everything: the package, a `btu-scheduler` system user,
`/etc/btu-scheduler/btu-scheduler.env`, and a systemd service. It asks for each setting, or takes
them as `BTU_SCHEDULER_*` environment variables:

```bash
curl -fsSL https://raw.githubusercontent.com/Datahenge/btu_scheduler_py/version-16/scripts/install-vps.sh \
  -o install-vps.sh
chmod +x install-vps.sh
sudo ./install-vps.sh
```

**In Docker**, [docker/standalone/](docker/standalone/README.md) is a complete Docker Compose example
in webserver mode, on the ERPNext stack's private network.

**By hand:**

```bash
python3 -m venv ~/venvs/btu-scheduler && source ~/venvs/btu-scheduler/bin/activate
git clone --branch version-16 https://github.com/Datahenge/btu_scheduler_py.git
cd btu_scheduler_py
pip install -e ".[direct]"      # direct mode (database drivers included)
# pip install -e .              # webserver mode
mkdir -p ~/.config/btu-scheduler
cp .env.example ~/.config/btu-scheduler/.env    # then edit it
btu-scheduler install-systemd --mode webserver   # optional: a systemd service (default --mode direct)
```

## Configure

Settings are environment variables starting with `BTU_SCHEDULER_`. The process environment wins over
the `.env` file. Required in both modes:

| Variable | What it is |
|----------|------------|
| `BTU_SCHEDULER_WEBSERVER_IP` | The Frappe web server's host name or address |
| `BTU_SCHEDULER_WEBSERVER_PORT` | Its port |
| `BTU_SCHEDULER_WEBSERVER_TOKEN` | `token <api_key>:<api_secret>` for the scheduler's User |
| `BTU_SCHEDULER_SCHEDULER_POLLING_INTERVAL` | Seconds between checks for due Schedules (`30` is typical) |
| `BTU_SCHEDULER_FULL_REFRESH_INTERNAL_SECS` | Seconds between full reloads of every Schedule (`30` is typical) |

Direct mode also needs the `BTU_SCHEDULER_SQL_*` and `BTU_SCHEDULER_RQ_*` settings. Every setting,
with its default, is in the [configuration reference](https://btu.datahenge.com/scheduler/configuration/).

## Run

```bash
btu-scheduler run-daemon        # the scheduler, in the foreground
btu-scheduler test              # diagnostics (skips the database and Redis checks in webserver mode)
btu-scheduler config show       # the settings it loaded, secrets hidden
btu-scheduler config path       # where it looks for its .env file
```

Under systemd: `sudo systemctl status btu-scheduler`, and `journalctl -u btu-scheduler -f` for its log.

## Develop

```bash
pip install -e ".[direct,development]"
python -m pytest src/btu_scheduler/tests
ruff check src && ruff format --check src
```

See [docs/technical/](docs/technical/) for the architecture, including why webserver mode exists
([04-webserver-only-architecture.md](docs/technical/04-webserver-only-architecture.md)), and the
decision records on Daylight Saving Time ([docs/adr_dst_fall_back_protection.md](docs/adr_dst_fall_back_protection.md)).

Cron times are computed with [croniter](https://github.com/pallets-eco/croniter) 6.1 or newer: its
Daylight Saving Time logic was rewritten in 6.1.0 (March 2026), and earlier versions give wrong times
at the clock changes.

## License

Dual-licensed under the MIT License and the Apache License 2.0; see [LICENSE.txt](LICENSE.txt).
Copyright Datahenge LLC and contributors.
