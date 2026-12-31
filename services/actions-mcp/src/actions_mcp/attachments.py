from __future__ import annotations

from pathlib import Path

from conclave_contracts.attachment_text import Unreadable, attachment_texts

from actions_mcp.outbound_checks import scan_outbound_dlp


def load_artifact_bytes(art: dict) -> bytes:
    """Load exact bytes for an email attachment artifact (inline content, local file://, or S3)."""
    if art.get("inline_content") is not None:
        return str(art["inline_content"]).encode("utf-8")
    uri = str(art.get("uri") or "").strip()
    if uri.startswith("file://"):
        p = Path(uri.removeprefix("file://"))
        if not p.is_file():
            raise ValueError(f"attachment file not found: {p.name}")
        return p.read_bytes()
    if uri.startswith("s3://"):
        import boto3

        rest = uri.removeprefix("s3://")
        bucket, _, key = rest.partition("/")
        if not bucket or not key:
            raise ValueError("invalid s3 attachment URI")
        obj = boto3.client("s3").get_object(Bucket=bucket, Key=key)
        return obj["Body"].read()
    raise ValueError("attachment bytes are not available for outbound delivery")


def scan_attachment_bytes_dlp(name: str, data: bytes, deny_regex: str = "") -> str | None:
    """Check an attachment's name and everything it says. A file that can't be read in full is not sent (H7/M-7)."""
    try:
        texts = [name, *attachment_texts(name, data)]
    except Unreadable as exc:
        return (
            f"outbound content blocked by DLP: {name} can't be checked for sensitive content, because {exc}"
        )
    return next((hit for text in texts if (hit := scan_outbound_dlp(text, deny_regex))), None)
