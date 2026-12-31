# Working in conclave-data

The tool servers agents use to reach documents, the warehouse, the CRM and the outside world. How they work is in the [README](README.md); this file is how to write code here.

## The rules

These rules are required for every change, whether a person or an agent makes it. Someone who has never seen this repo should find the right file from the folder names and understand it in one read.

**Files and folders**

- One file does one job, and its name says which. If you need "and" to describe it, split it.
- Aim for under 300 lines. Split a file before it reaches 500. Tests may be a little longer.
- Group by what the product does (`approvals/`, `documents/`), not by kind of code. When a folder has more than about 12 files, give the topics inside it folders of their own.
- Use plain, specific names. Never `utils`, `misc`, `common`, `helpers2`, `part1` or `new_`, and no abbreviation the product itself doesn't use.
- Import from the file that defines the thing. No re-export files and no compatibility aliases; when something moves, update every caller in the same change.

**Functions**

- One function is one step. Aim for under 40 lines, and split it before it reaches 100. `tests/house_rules` fails at 100. Tests are not counted.
- A long job reads as a short list of named steps. Return early instead of nesting.
- State that several steps need is one named object, not ten parameters that travel together.
- Name each shared shape once and import it. Don't write the same type out twice.

**Comments**

- Don't write comments. Make the name or the structure say it instead.
- The exceptions are lines a tool reads (`# noqa`, `# fmt: skip`, `# type: ignore`) and SQL migrations and configuration files.

**Changes**

- Tidying and changing behaviour are separate commits. A tidying commit changes no result, message, route, log event or stored value.
- Leave no dead code, unused options or commented-out lines.
- Fix the rule break you touch; don't copy it because the file next door does it.
- When a file moves or is renamed, correct the README and this file in the same change.

## Where things go

| Path | What belongs there |
| --- | --- |
| `services/<name>-mcp/src/<name>_mcp/tools/` | The tools that server offers |
| `services/<name>-mcp/src/<name>_mcp/` | What the tools use: queries, access checks, results |
| `services/actions-mcp/…/relay/` | Sending approved emails and messages |
| `services/crm-mock/` | A stand-in for the CRM |
| `packages/conclave-seed/` and `seed/` | The demo firm: the code that loads it and its data |
| `tests/<server>/` | Tests |

## Python

- Python 3.12, `ruff` with 110 columns. Type every function's parameters and result.
- A domain folder has `schemas.py` for request and response models, `router.py` for its routes, and plainly named modules for the work. A folder with several routers calls them `<topic>_router.py`. When the routes outgrow one file they go in `routes/`, one topic per file.
- A route is thin: it checks who is asking, calls one domain function and returns the result. SQL and rules live in the domain function.
- Modules that register things expose `add_<topic>_routes(router, …)` or `add_<topic>_tools(server, …)`. Nothing registers itself as a side effect of being imported, except where a package's `__init__.py` exists for that.
- A check raises one refusal exception that carries the reason. Don't pass error tuples around.
- Docstrings are allowed only where they earn their place: on a module or function whose purpose the name can't carry, and wherever a framework shows them (API descriptions, tool descriptions, command help). They are part of the program there, so changing one changes behaviour.

## Rules of this repo

- The servers have the same shape: `server.py` builds the server, `settings.py` reads the environment, `tools/` has one file per topic, `results.py` turns rows into answers. Give a new server that shape.
- Every tool checks its token with the shared kit from core and returns the labels of what it read. A tool never trusts a person, room or label named in its arguments.
- An email or message goes out through the outbox in `actions-mcp`, so that it is sent once. A tool that writes to another system sends an idempotency key or checks what is there first.
- A tool's name, parameters and docstring are what the agent reads. Changing them changes behaviour.

## Tests

- `tests/<domain>/[<subject>/]test_<topic>.py`, with the same domain names as the source.
- Shared helpers go in that folder's `helpers.py` and fixtures in its `conftest.py`. Import them absolutely: `from tests.<domain>.helpers import …`.
- A test passes alone and in any order. Each one makes the rows it needs.
- Patch a function where it is looked up, not where it is defined.

## Before you say it is done

```bash
# needs Postgres and ../conclave-core, see the README
uv sync --locked --all-packages
uv run ruff check .
uv run ruff format --check .
uv run pytest
```

All of it must pass. If something can't be run, say so.
