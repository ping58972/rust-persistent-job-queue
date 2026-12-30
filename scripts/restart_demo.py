"""Run a real HTTP process restart against a temporary database and port."""
from contextlib import contextmanager
from pathlib import Path
from subprocess import PIPE, Popen
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import json
import sys


@contextmanager
def server(binary, db):
    with Popen([binary, "--db", db, "--port", "0", "--workers", "2", "--capacity", "4"], stdout=PIPE, text=True) as process:
        try:
            address = process.stdout.readline().strip().removeprefix("Listening on ")
            assert address.startswith("http://127.0.0.1:"), address
            yield address
        finally:
            process.kill()
            process.wait(timeout=5)


def request(address, path, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    headers = {"Content-Type": "application/json"} if data is not None else {}
    with urlopen(Request(f"{address}{path}", data=data, headers=headers), timeout=3) as response:
        return json.load(response)


def wait_for(address, ids, wanted):
    deadline = monotonic() + 15
    while monotonic() < deadline:
        rows = [request(address, f"/jobs/{job}") for job in ids]
        if [row["status"] for row in rows] == wanted:
            return rows
        sleep(0.02)
    raise RuntimeError(f"Jobs did not reach {wanted}: {rows}")


def main(binary):
    with TemporaryDirectory() as temp:
        db = Path(temp) / "jobs.db"
        ids = []
        with server(binary, db) as address:
            for value in range(1, 5):
                ids.append(request(address, "/jobs", {"value": value, "delay_ms": 1800})["id"])
            try:
                request(address, "/jobs", {"value": 5, "delay_ms": 0})
                raise AssertionError("accepted a fifth active job")
            except HTTPError as error:
                assert error.code == 429, error
            wait_for(address, ids, ["running", "running", "queued", "queued"])
            print("Two workers claimed two jobs, two remained queued.")
            print("A fifth submission received HTTP 429 at the four-job capacity.")
            print("Killed the server while two jobs were running.")
        with server(binary, db) as address:
            rows = wait_for(address, ids, ["done"] * 4)
            results = [row["result"] for row in rows]
            attempts = [row["attempts"] for row in rows]
            assert results == [1, 4, 9, 16], results
            assert attempts == [2, 2, 1, 1], attempts
            print(f"After restart, 4/4 jobs finished with results {results}.")
            print(f"Attempt counts {attempts} confirm two interrupted jobs were retried.")


if __name__ == "__main__":
    main(sys.argv[1])
