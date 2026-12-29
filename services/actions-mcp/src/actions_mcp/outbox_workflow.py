"""One workflow per outgoing email. It carries the row's id and nothing of the email: Temporal must not hold content."""

from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

MAX_LOOKS = 500  # then a fresh history


@workflow.defn(name="attendEmail")
class AttendEmail:
    @workflow.run
    async def run(self, outbox_id: str) -> str:
        for _ in range(MAX_LOOKS):
            # Repeating it is safe: a row is marked "sending" before the mail service is called, and such a row is
            # never sent again. So the activity may be tried for as long as the database is away.
            status, again_in = await workflow.execute_activity(
                "attend_email",
                outbox_id,
                start_to_close_timeout=timedelta(minutes=3),
                retry_policy=RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(minutes=1)),
            )
            if again_in is None:
                return status
            await asyncio.sleep(again_in)
        workflow.continue_as_new(outbox_id)
