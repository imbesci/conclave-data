from __future__ import annotations


class NotAccepted(Exception):
    """The mail service refused this very email. Trying again would not help."""


class MaybeSent(Exception):
    """The connection broke after the email was handed over, so nobody can say whether it went out."""
