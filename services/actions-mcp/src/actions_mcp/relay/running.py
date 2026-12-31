from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

from temporalio import activity
from temporalio.client import Client
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError
from temporalio.worker import Worker

from actions_mcp.outbox_workflow import AttendEmail
from actions_mcp.relay.clients import close_resources
from actions_mcp.relay.delivering import Step, attend
from actions_mcp.relay.rows import _open_rows_with_trace, open_rows
from actions_mcp.relay.settings import RECHECK_SECONDS, SENDERS, TASK_QUEUE

log = logging.getLogger("actions-relay")


def relay_once(url: str | None = None) -> int:
    """Do what is due for every open row, without Temporal. Returns how many emails were sent."""
    sent = 0
    for oid in open_rows(url):
        step = attend(oid, url)
        if step.again_in == 0:
            attend(oid, url)
        sent += step.status == "sent"
    return sent


@activity.defn(name="attend_email")
def attend_email(outbox_id: str) -> Step:
    try:
        return attend(outbox_id)
    except Exception as exc:
        log.exception("outbox row %s could not be looked after; trying again", outbox_id)
        raise ApplicationError("the outbox row could not be looked after", type=type(exc).__name__) from None


class Starter:
    """Sees to it that every open row has its workflow."""

    def __init__(self, client: Client, task_queue: str = TASK_QUEUE) -> None:
        self.client, self.task_queue = client, task_queue
        self.started: dict[str, float] = {}

    async def round(self) -> None:
        from conclave_telemetry import start_span

        rows = await asyncio.to_thread(_open_rows_with_trace)
        still_open = {r["outbox_id"] for r in rows}
        self.started = {oid: at for oid, at in self.started.items() if oid in still_open}
        now = time.monotonic()
        for r in rows:
            oid = r["outbox_id"]
            if now - self.started.get(oid, float("-inf")) < RECHECK_SECONDS:
                continue
            parent_carrier = {"traceparent": r["traceparent"]} if r.get("traceparent") else None
            with start_span(
                "outbox.start_workflow",
                parent_carrier=parent_carrier,
                outbox_id=oid,
                task_id=r.get("task_id"),
                approval_id=r.get("approval_id"),
            ):
                await self.client.start_workflow(
                    AttendEmail.run,
                    oid,
                    id=f"conclave-email-{oid}",
                    task_queue=self.task_queue,
                    id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE,
                    id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
                )
            self.started[oid] = now

    async def run(self, interval: float) -> None:
        while True:
            try:
                await self.round()
            except Exception:
                log.exception("the relay could not finish a round; trying again")
            await asyncio.sleep(interval)


def email_worker(client: Client, threads: ThreadPoolExecutor, task_queue: str = TASK_QUEUE) -> Worker:
    """The worker for these workflows. ``threads`` needs room for SENDERS.

    Note: ``TracingInterceptor`` is installed on the Temporal ``Client`` in ``_connect()`` and
    automatically inherited by ``Worker``; adding it again here would emit duplicate spans.
    """
    return Worker(
        client,
        task_queue=task_queue,
        workflows=[AttendEmail],
        activities=[attend_email],
        activity_executor=threads,
        max_concurrent_activities=SENDERS,
        graceful_shutdown_timeout=timedelta(seconds=25),
    )


async def _connect() -> Client:
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
    from temporalio.contrib.opentelemetry import TracingInterceptor

    tracing = TracingInterceptor()
    tracing.text_map_propagator = TraceContextTextMapPropagator()
    address = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
    while True:
        try:
            return await Client.connect(
                address,
                namespace=os.environ.get("TEMPORAL_NAMESPACE", "default"),
                interceptors=[tracing],
            )
        except Exception as exc:
            log.warning("Temporal at %s is not reachable yet: %s", address, exc)
            await asyncio.sleep(2)


async def serve(interval: float) -> None:
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    client = await _connect()
    with ThreadPoolExecutor(max_workers=SENDERS, thread_name_prefix="email") as threads:
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(email_worker(client, threads).run())
            tasks.create_task(Starter(client).run(interval))


def main() -> None:
    from conclave_telemetry import setup_telemetry, shutdown_telemetry

    setup_telemetry("conclave-actions-relay")
    try:
        parser = argparse.ArgumentParser(description="Send queued Conclave actions")
        parser.add_argument(
            "--once", action="store_true", help="do what is due now and stop, without Temporal"
        )
        parser.add_argument("--interval", type=float, default=2.0, help="seconds between looks for new rows")
        args = parser.parse_args()
        if args.once:
            print(f"sent {relay_once()}")
            return
        with contextlib.suppress(asyncio.CancelledError, KeyboardInterrupt):
            asyncio.run(serve(args.interval))
    finally:
        close_resources()
        shutdown_telemetry()
