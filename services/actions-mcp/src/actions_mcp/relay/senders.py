from __future__ import annotations

import json
import mimetypes
import os
from email.message import EmailMessage
from pathlib import Path
from typing import Any

import httpx

from actions_mcp.relay.clients import _http_post, _ses_client
from actions_mcp.relay.errors import MaybeSent, NotAccepted


def _send_local(row: dict) -> None:
    path = Path(os.environ.get("CONCLAVE_MAILBOX", "/tmp/conclave-mailbox.jsonl"))
    with path.open("a") as f:
        f.write(json.dumps({"outbox_id": row["outbox_id"], "kind": row["kind"], **row["payload"]}) + "\n")


def _send_ses(row: dict) -> None:
    from botocore.exceptions import ClientError, HTTPClientError

    domain = os.environ.get("CONCLAVE_EMAIL_DOMAIN", "").strip()
    sender = os.environ.get("CONCLAVE_EMAIL_FROM", "").strip()
    if not domain or domain == "example.com" or not sender or sender.endswith("@example.com"):
        raise RuntimeError(
            "CONCLAVE_EMAIL_DOMAIN and CONCLAVE_EMAIL_FROM must be configured to real domains for SES relay mode"
        )
    p = row["payload"]
    subject_str = str(p.get("subject") or "")
    if "\r" in subject_str or "\n" in subject_str:
        raise NotAccepted("email subject cannot contain newline characters")
    to_addrs = [f"{u}@{domain}" for u in p["to"]]
    client = _ses_client()
    if p.get("attachments"):
        verified = row.get("_verified_attachments")
        if not verified or len(verified) != len(p["attachments"]):
            raise NotAccepted("approved attachment bytes could not be verified before sending")
        try:
            msg = EmailMessage()
            msg["From"] = sender
            msg["To"] = ", ".join(to_addrs)
            msg["Subject"] = subject_str
            msg.set_content(str(p["body"]))
            for att in verified:
                ctype, _ = mimetypes.guess_type(att["name"])
                maintype, _, subtype = (ctype or "application/octet-stream").partition("/")
                msg.add_attachment(
                    att["bytes"], maintype=maintype, subtype=subtype or "octet-stream", filename=att["name"]
                )
            raw_bytes = msg.as_bytes()
        except ValueError as exc:
            raise NotAccepted(f"invalid email header or MIME payload: {exc}") from exc
        content: dict[str, Any] = {"Raw": {"Data": raw_bytes}}
    else:
        content = {"Simple": {"Subject": {"Data": subject_str}, "Body": {"Text": {"Data": p["body"]}}}}
    try:
        client.send_email(
            FromEmailAddress=sender,
            Destination={"ToAddresses": to_addrs},
            Content=content,
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("MessageRejected", "BadRequestException"):
            raise NotAccepted(str(exc)) from exc
        raise
    except HTTPClientError as exc:
        raise MaybeSent(str(exc)) from exc


def _send_teams_production(row: dict) -> None:
    """H8 + L-2: Fail closed in production unless an outbound Teams webhook URL and dedicated bearer token are set.

    Never sends internal cluster service credentials to CONCLAVE_TEAMS_OUTBOUND_URL, and classifies post-send
    timeouts/read errors as MaybeSent so the relay never sends duplicates.
    """
    outbound_url = os.environ.get("CONCLAVE_TEAMS_OUTBOUND_URL", "").strip()
    outbound_token = os.environ.get("CONCLAVE_TEAMS_OUTBOUND_TOKEN", "").strip()
    if not outbound_url or not outbound_token:
        raise NotAccepted(
            "Teams outbound delivery is not configured in production (CONCLAVE_TEAMS_OUTBOUND_URL and CONCLAVE_TEAMS_OUTBOUND_TOKEN required)"
        )
    try:
        resp = _http_post(
            outbound_url,
            headers={
                "Authorization": f"Bearer {outbound_token}",
                "Content-Type": "application/json",
                "Idempotency-Key": str(row["outbox_id"]),
            },
            json={
                "outbox_id": row["outbox_id"],
                "space_id": row.get("space_id"),
                "requested_by": row.get("requested_by"),
                **row["payload"],
            },
            timeout=15,
        )
    except (httpx.TimeoutException, httpx.ReadError, httpx.RemoteProtocolError) as exc:
        raise MaybeSent(str(exc)) from exc
    if 400 <= resp.status_code < 500:
        raise NotAccepted(f"Teams outbound endpoint refused delivery ({resp.status_code}): {resp.text[:200]}")
    resp.raise_for_status()
