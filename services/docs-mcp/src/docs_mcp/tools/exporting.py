from __future__ import annotations

import json

from conclave_mcp_kit import ArtifactStore, CoreClient, labeled_result, labeled_tx, refused, text_result
from mcp.types import CallToolResult

from docs_mcp.markdown import _render_export_markdown
from docs_mcp.settings import SERVER, store_url


def add_exporting_tools(server, core: CoreClient | None, artifacts: ArtifactStore | None, guard) -> None:
    @server.tool(
        name="export",
        description="Export library documents as one markdown artifact that the sandbox can load, to work through long or "
        "many documents in Python. Returns the artifact id, not the text.",
    )
    async def export(doc_ids: list[str], name: str = "documents.md") -> CallToolResult:
        try:
            call = await guard.check("export")
        except PermissionError as exc:
            return refused(exc)
        permitted = list(call.permitted)
        async with labeled_tx(store_url(), permitted, application_name=call.claims.task_id) as conn:
            docs = await (
                await conn.execute(
                    "select doc_id, title, label_id from document where doc_id = any(%s) and label_id = any(%s::int[]) order by doc_id",
                    (doc_ids, permitted),
                )
            ).fetchall()
            if not docs:
                return text_result(
                    json.dumps(
                        {
                            "error": "nothing to export",
                            "doc_ids": doc_ids,
                            "lookup_tools": ["docs__search"],
                            "hint": "Call docs__search to obtain readable doc_id values before calling docs__export.",
                        }
                    ),
                    is_error=True,
                )
            found_ids = [d["doc_id"] for d in docs]
            chunks = await (
                await conn.execute(
                    "select doc_id, text, label_id from chunk where doc_id = any(%s) and label_id = any(%s::int[]) order by doc_id, ord",
                    (found_ids, permitted),
                )
            ).fetchall()
        data, label_ids = _render_export_markdown(docs, chunks)
        uri = await artifacts.put(call.claims.space, call.claims.epoch, name, data)
        artifact_id = await core.create_artifact(
            space_id=call.claims.space,
            epoch=call.claims.epoch,
            task_id=call.claims.task_id,
            label_ids=label_ids,
            uri=uri,
            kind="markdown",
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
            payload=[{"artifact_id": artifact_id, "documents": [d["doc_id"] for d in docs]}],
        )
