import json
import socket
import sys
from urllib.error import URLError
from urllib.request import urlopen


def ready(role: str) -> bool:
    endpoint = "overview" if role == "jobmanager" else "taskmanagers"
    with urlopen(f"http://jobmanager:8081/{endpoint}", timeout=2) as response:
        payload = json.load(response)
    if role == "jobmanager":
        return payload.get("flink-version") == "1.20.6"
    return any(worker["id"] == socket.gethostname() for worker in payload["taskmanagers"])


if __name__ == "__main__":
    try:
        if not ready(sys.argv[1]):
            sys.exit("Flink JobManager or TaskManager is not ready")
    except (URLError, TimeoutError, ValueError, KeyError) as error:
        sys.exit(f"Flink readiness check failed: {error}")
