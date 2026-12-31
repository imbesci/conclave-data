from __future__ import annotations

import csv
import io
import json

from conclave_mcp_kit import ArtifactStore, CoreClient, labeled_result, labeled_tx, refused, text_result
from mcp.types import CallToolResult

from store1_mcp.csv_cells import _csv_cell
from store1_mcp.settings import SERVER, store_url


def add_exporting_tools(server, core: CoreClient | None, artifacts: ArtifactStore | None, guard) -> None:
    @server.tool(
        name="export",
        description="Export matching warehouse records as a CSV artifact that the sandbox can load, for charts, models or "
        "analysis in Python over many rows. Returns the artifact id, not the rows.",
    )
    async def export(query: str, kind: str | None = None, name: str = "store1-export.csv") -> CallToolResult:
        try:
            call = await guard.check("export")
        except PermissionError as exc:
            return refused(exc)
        async with labeled_tx(store_url(), call.permitted, application_name=call.claims.task_id) as conn:
            rows = await (
                await conn.execute(
                    """
                    select record_id, kind, title, body, label_id from record
                    where label_id = any(%(permitted)s::int[])
                      and (%(q)s = '' or tsv @@ websearch_to_tsquery('english', %(q)s))
                      and (%(kind)s::text is null or kind = %(kind)s)
                    order by record_id limit 5001
                    """,
                    {"permitted": list(call.permitted), "q": query.strip(), "kind": kind},
                )
            ).fetchall()
        if not rows:
            return text_result(
                json.dumps(
                    {
                        "error": "nothing matched",
                        "query": query,
                        "kind": kind,
                        "lookup_tools": ["store1__search"],
                        "hint": "Broaden query/kind or call store1__search first to verify matching warehouse records.",
                    }
                ),
                is_error=True,
            )
        more, rows = len(rows) > 5000, rows[:5000]
        fields = sorted({k for r in rows for k in r["body"]})
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow([_csv_cell(col) for col in ("record_id", "kind", "title", *fields)])
        for r in rows:
            writer.writerow(
                [
                    _csv_cell(v)
                    for v in (r["record_id"], r["kind"], r["title"], *(r["body"].get(f, "") for f in fields))
                ]
            )
        data = buf.getvalue().encode()
        label_ids = sorted({r["label_id"] for r in rows})
        uri = await artifacts.put(call.claims.space, call.claims.epoch, name, data)
        artifact_id = await core.create_artifact(
            space_id=call.claims.space,
            epoch=call.claims.epoch,
            task_id=call.claims.task_id,
            label_ids=label_ids,
            uri=uri,
            kind="csv",
            name=name,
            size_bytes=len(data),
        )
        return await labeled_result(
            call,
            core,
            SERVER,
            [],
            extra_label_ids=label_ids,
            artifact_ids=[artifact_id],
            summary=f"exported {len(rows)} rows to {artifact_id}"
            + (
                " (more records match; only the first 5,000 are in the file, so narrow the search for the rest)"
                if more
                else ""
            ),
            payload=[
                {
                    "artifact_id": artifact_id,
                    "rows": len(rows),
                    "columns": ["record_id", "kind", "title", *fields],
                }
            ],
        )
