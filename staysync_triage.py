import os

import requests


TRIAGE_JOB_TYPE = "staysync_triage"


class PermanentTriageError(Exception):
    """A failed delivery that would give the same result on retry."""


def deliver_triage(payload):
    base_url = os.environ.get("STAYSYNC_API_URL", "").rstrip("/")
    token = os.environ.get("STAYSYNC_WORKER_TOKEN")
    if not base_url or not token:
        raise PermanentTriageError("StaySync callback is not configured.")

    try:
        response = requests.post(
            f"{base_url}/api/internal/triage",
            json=payload,
            headers={"Authorization": f"Bearer {token}"},
            timeout=(3, 25),
            allow_redirects=False,
        )
    except requests.RequestException:
        raise RuntimeError("StaySync callback connection failed or timed out.") from None

    if response.status_code == 204:
        return
    message = f"StaySync callback returned HTTP {response.status_code}."
    if response.status_code in (408, 429) or response.status_code >= 500:
        raise RuntimeError(message)
    raise PermanentTriageError(message)
