from __future__ import annotations

import os

RETRY_HOURS = float(os.environ.get("CONCLAVE_RELAY_RETRY_HOURS", "24"))


MAX_PAUSE_SECONDS = 300


SENDING_MINUTES = 5


MAX_REPORTS = 180


FROZEN_PAUSE = 15.0


BUSY_PAUSE = 5.0


SENDERS = 8


RECHECK_SECONDS = 60.0


TASK_QUEUE = "conclave-actions"


NOTE_REFUSED = "The mail service refused this email, so it was not sent."


NOTE_GAVE_UP = "This email could not be sent for too long, so it was not sent."


NOTE_UNCONFIRMED = "Sending was interrupted, so this email may or may not have gone out. Check with the recipients before sending it again."


_KIND_TO_TOOL = {"email": "actions.email_send", "teams": "actions.teams_send"}
