# conclave-data

The data namespace of Conclave: the MCP servers agents use to read the firm's three data stores, and the one
server they use to act outside Conclave. Every server accepts only a short-lived task token that the broker in
[conclave-core](https://github.com/imbesci/conclave-core) minted for that server and that tool, and returns only
what everyone in the space may see.

| Store | Server | Tools | How access is enforced |
|---|---|---|---|
| 1. Warehouse (exposures, positions, deals, memos) | `store1` | `search`, `get`, `aggregate`, `export` | Postgres row-level security on the record's label |
| 2. Documents (research, credit reviews) | `docs` | `search` (pgvector), `read`, `export` | Row-level security on documents and chunks |
| 3. CRM (client call and meeting notes) | `crm` | `search`, `get` | Asked once per participant; a note is kept only if everyone can see it |
| Actions | `actions` | `email_send` | Flow check against recipients, requester approval, outbox |

Writing code here? Follow [AGENTS.md](AGENTS.md).

## How a call is checked

1. The harness asks the broker for a token for one tool (`store1.search`). The broker checks that the task
   is running, its epoch wasn't revoked, the agent's definition includes the tool, and Cedar allows it. The
   token lives 5 minutes, is ES256-signed, and its audience is this one server.
2. The server verifies the token (`conclave-mcp-kit` in conclave-core, through the MCP SDK's token verifier with audience
   validation), checks that it names this exact tool, and reads the epoch fresh from core. A revoked epoch
   is refused at once, even with minutes left on the token.
3. Stores 1 and 2 open a read-only transaction as `conclave_mcp_reader` with `app.permitted_labels` set to the
   epoch's permitted label IDs. Row-level security (`FORCE`d, so table owners are covered) returns only
   matching rows. A missing setting means an empty set, so a bug fails closed.
   In the warehouse's history, each snapshot also holds the date it was replaced, so a record that moved to a
   label the room may not read drops out of past-date figures from that day on.
4. Store 3 can't apply labels, so the server asks it as each participant and keeps the intersection. Each
   note's ACL becomes a label, `any_of: [user:ana, user:ben]`, interned in the catalog. In a division space
   the audience is declared by policy, not by people, so per-user notes never qualify there.
5. Results carry `_meta.conclave` (label IDs, epoch, task, artifact IDs) for the harness, and every read is
   reported to core, whose read log is what delivery and flow checks trust.
6. Aggregates and exports carry the labels of every row that went into them. Exports go to S3 (a folder
   locally) as labeled artifacts that a sandbox can load by ID.
7. `actions.email_send` runs the flow check (everything the task tree has read must be readable by every
   recipient), then asks the requester for approval keyed by a digest of the exact arguments. The first
   call returns `approval_required`; the same call after approval is queued in the outbox once. A refusal
   never says which data blocked it.
   Every attachment is read in full first (`conclave_contracts.attachment_text`): by core before anyone is asked, and
   again just before sending. A file that can't be read, such as a damaged or password-protected one, isn't sent, and
   the answer says why.
8. The relay sends each queued email once. Each has its own Temporal workflow (`conclave-email-<outbox id>`), so one
   that is stuck holds up no other; the outbox row stays the record, and Temporal gets the row's id, never the email.
   A stopped or lost workflow is started again within a minute. While the mail service is down it keeps trying for 24 hours
   (`relay.retryHours`, `CONCLAVE_RELAY_RETRY_HOURS`). If sending is interrupted halfway, the row becomes
   `unconfirmed` and is not sent again, because it may have gone out. Whatever ends as `failed`, `blocked` or
   `unconfirmed` is reported to core (`POST /v1/approvals/{id}/delivery`), which tells people.

## Layout

```
packages/conclave-seed      the demo firm: people and spaces in core, labeled data in stores 1 and 2
services/store1-mcp      store 1 server and schema
services/docs-mcp        store 2 server, schema and embedders (hashing locally, Titan V2 on Bedrock)
services/crm-mcp         store 3 server
services/crm-mock        stand-in for the outside CRM (per-user ACLs, on-behalf-of queries)
services/actions-mcp     actions server, outbox schema and relay (mailbox file locally, SES on AWS)
seed/                    world.json, store1.json, crm.json, docs/*.md, with canary strings in restricted records
deploy/helm/conclave-data   Deployments, Services, migration Job, default-deny network policy
tests/                   integration tests against a real core
```

## Run the tests

Needs Postgres 16 with pgvector on `localhost:5432` (trust auth) and conclave-core checked out next to this repo.

```sh
git clone https://github.com/imbesci/conclave-core ../conclave-core
uv sync --all-packages
uv run pytest
```

The outgoing email test also needs the `temporal` command and is skipped without it. `tests/actions/histories` holds a recorded
workflow that newer code must still be able to continue; `tests/actions/test_outbox_workflow.py` says how to add one.

The integration tests boot session, policy and broker from conclave-core and all four MCP servers on local
ports, seed the demo firm, and check the worked example: Ana (research, credit, deal-falcon) and Ben
(research, credit, wealth-clients) in one room see only research and credit data; canaries from Falcon,
wealth and equities records never appear; aggregates leave out the client's holdings; CRM notes only one of
them can see stay out; per-user notes never reach a division space; tokens are bound to one server and one
tool; a revocation stops a token mid-life; email needs a passing flow check and the requester's approval,
and is queued once.

## Run locally

The local stack in conclave-platform starts everything. To run this repo's servers by hand against a running
core:

```sh
uv run conclave-seed                 # needs core at CONCLAVE_SESSION_URL / CONCLAVE_POLICY_URL
uv run crm-mock &                 # :8290
PORT=8201 uv run store1-mcp &     # each server serves MCP at /mcp
PORT=8202 uv run docs-mcp &
PORT=8203 uv run crm-mcp &
PORT=8204 uv run actions-mcp &
uv run actions-relay              # needs Temporal at TEMPORAL_ADDRESS; --once takes one step per email without it
```

## Deploy

The image is built from the folder holding both repos (`docker build -f conclave-data/Dockerfile .`), because
the shared contracts come from conclave-core. The Helm chart runs a pre-upgrade migration Job as the store
admin, then the servers as `conclave_mcp_reader` and `conclave_actions_writer` signing in with RDS IAM tokens. The
pod's role grants `rds-db:connect` for those users only, S3 access to the artifact bucket, Bedrock for
embeddings and SES for the relay. The relay needs Temporal (`temporal.address`). CI needs a `CONCLAVE_REPOS_TOKEN` secret only if conclave-core is private.
