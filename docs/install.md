# Install and setup

Two scripts at the repo root. Both are plain bash, safe to re-run, and never use sudo or the system Python's pip.

## install.sh

    ./install.sh [--no-mcp] [--with-tests] [--python PATH] [--dry-run] [-h]

| Flag | Effect |
|---|---|
| `--no-mcp` | skip `requirements-mcp.lock` and the `[mcp]` extra |
| `--with-tests` | also install the `[test]` extra (pytest, respx) |
| `--python PATH` | use this Python 3.12 instead of `python3.12` from PATH |
| `--dry-run` | print the steps, change nothing |

Steps: find Python 3.12 (otherwise an error with the install hint: `brew install python@3.12` on macOS,
`sudo apt install python3.12 python3.12-venv` on Debian/Ubuntu, which you run yourself); create `.venv` if absent
(an existing one is kept); `pip install -r requirements.lock`, then `-r requirements-mcp.lock`; `pip install -e .`
(with `[mcp]` and/or `[test]` as chosen); `pip check`. It ends by printing what it did, what it left alone and the next
step, `./setup.sh`. Re-running reinstalls the pinned versions (no change when they match) and keeps `.venv`.

It never: creates or touches the data home (`~/.datafeeder`), enables a provider, starts a daemon, opens the network
beyond pip's package downloads.

## setup.sh

A re-runnable wizard over `.venv/bin/datafeeder`. Run it bare for the interactive mode: it shows the shipped example
providers and domains labelled "example, not a recommendation", then asks each question with a plain prompt. **Nothing
has a default; an empty answer skips the step.** Input is validated before anything is changed; one bad answer rejects
the run with a message and no partial change.

    ./setup.sh [--home DIR] [--instance NAME] [--port N] --non-interactive [steps]

`--home`, `--instance`, `--port` are passed to every CLI call (default: the program's own, `DATAFEEDER_HOME` or
`~/.datafeeder`). With `--non-interactive` nothing is asked and only the flagged steps run (no flags: nothing changes).

| Step flag (repeatable ones marked *) | CLI call |
|---|---|
| `--allow-domain HOST` * | `domains allow HOST` (the real Cboe host is `cdn-api.cboe.com`) |
| `--enable-provider NAME:SECONDS[:BACKFILL_DAYS]` * | `providers enable NAME [--interval SECONDS] [--backfill-days N]` |
| `--watch SYMBOL` * | `watch add SYMBOL` |
| `--contact EMAIL` | `contact set EMAIL` |
| `--token-file [PATH]`, `--token-name NAME` | `tokens create NAME --file PATH`; name default `trading`, path default `<home>/secrets/datafeeder.token`; an existing file is never overwritten (the step is skipped with a message) |
| `--start` | `start`, then checks `GET /v1/health` |
| `--register-mcp` / `--register-mcp-run` | prints `claude mcp add datafeeder -- <abs>/.venv/bin/datafeeder [--home .. --instance ..] mcp --token-file PATH`; the `-run` form also executes it when `claude` is on PATH |
| `--collect-once` | `collect once`: **the only step that uses the network** (explicit flag, or a `y` in interactive mode) |

The token is written to its file (mode 600) and never printed. The wizard ends with `datafeeder status` and the exact
commands to run the daemon, collect once and read bars.

## Uninstall

Delete `.venv` (and the repo if you like) and the data home (`~/.datafeeder`, or your `--home`). Nothing else is installed.

## Agents and the trading system

- An agent host registers the MCP server with the command `setup.sh --register-mcp` prints (see `docs/mcp.md`); copy
  `skills/datafeeder/` into the host's skills folder. The daemon must be running (`datafeeder start`).
- A reader such as the trading system calls the REST API (`docs/datafeeder_api.md`) with the token as a Bearer header.
  Create the token with `--token-file PATH`, keep the file outside any repo, and let the reader read the file at run time:
  `curl -H "Authorization: Bearer $(cat ~/.datafeeder/secrets/datafeeder.token)" http://127.0.0.1:8703/v1/bars/NVDA?limit=20`.
  Tokens expire (30 days by default, 90 at most): renew with `datafeeder tokens rotate NAME`.

## Tests

`tests/test_install_setup.py` runs both scripts offline in temp dirs with a fake HOME: `install.sh` against a stub
Python (no real pip), `setup.sh` against the real CLI and a temp home. No daemon or network step is tested there.
