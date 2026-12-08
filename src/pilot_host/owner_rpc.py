"""Make a single owner request to this checkout's running loopback Host."""

import json
import uuid
from urllib.parse import urlsplit, urlunsplit

import httpx


def owner_request(root, api, operation, payload, *, port=None, timeout=45):
    try:
        entry = urlsplit(json.loads((root / ".local/harness-web/entry.json").read_text(encoding="utf-8"))["url"])
    except (OSError, KeyError, TypeError, ValueError):
        raise ValueError("Pilot Host entry is unavailable; start this project's local Host") from None
    if (entry.username is not None or entry.password is not None or entry.scheme not in {"http", "https"}
            or entry.hostname not in {"localhost", "127.0.0.1", "::1"}):
        raise ValueError("Owner CLI only connects to the local Pilot Host")
    if port is not None and port != (entry.port or (443 if entry.scheme == "https" else 80)):
        raise ValueError("Port does not match this project's running Pilot Host")
    origin = urlunsplit((entry.scheme, entry.netloc, "", "", ""))
    try:
        with httpx.Client(timeout=timeout, trust_env=False, follow_redirects=False) as client:
            login = client.get(entry.geturl())
            if not login.is_redirect:
                login.raise_for_status()
            response = client.post(f"{origin}/{api}/{operation}", json={
                "type": "client-request", "rpcId": str(uuid.uuid4()), "method": operation, "payload": payload,
            })
            response.raise_for_status()
            result = response.json()["result"]
    except httpx.HTTPStatusError as error:
        raise ValueError(f"Pilot Host returned HTTP {error.response.status_code}") from None
    except httpx.RequestError:
        raise ValueError("Pilot Host unavailable; verify the service and port") from None
    if not result["ok"]:
        raise ValueError(result["error"]["message"])
    return result["value"]
