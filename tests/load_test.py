"""
Concurrency / load test over the network (the real evidence for Level 1).

For every repetition a clean server is started as a separate process, so the store is empty.

  Test A (capacity race): 300 clients insert different new keys at the same time.
                          Expected: exactly 256 OK, 44 ERR FULL, STATS 256.
  Test B (same key):      50 clients write different values to the same key.
                          Expected: 50 OK, STATS 1, GET returns one of the written values.

Run (from the repository root; no need to start a server by hand):
    python -m tests.load_test
    python -m tests.load_test --repeat 20 --port 5100
"""

import argparse
import subprocess
import sys
import threading
import time

from client.client import KVClient, KVError
from common.protocol import ERR_FULL, MAX_KEYS, RESP_OK

HOST = "127.0.0.1"
CLIENT_TIMEOUT = 15.0     # answers may be delayed under load; kept wider than the normal 3 s


def start_server(port):
    """Starts the server as a separate process and waits until it accepts connections."""
    proc = subprocess.Popen(
        [sys.executable, "-m", "server.server", "--port", str(port)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    for _ in range(50):                       # wait at most ~5 s
        if proc.poll() is not None:
            raise RuntimeError(f"Server did not start (port {port} may be in use)")
        try:
            with KVClient(HOST, port, timeout=1.0) as c:
                c.send_command("STATS")
            return proc
        except KVError:
            time.sleep(0.1)
    proc.kill()
    raise RuntimeError(f"Server on port {port} was not ready within 5 s")


def stop_server(proc):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()


def send_concurrently(port, commands):
    """Opens one client per command; once all are connected, sends the commands AT THE SAME TIME.

    Returns: (list of answers, number of connection retries)
    Without the barrier the threads would run one after another and there would hardly be a race.
    """
    n = len(commands)
    barrier = threading.Barrier(n)
    answers = [None] * n
    retries = [0] * n

    def worker(i):
        c = KVClient(HOST, port, timeout=CLIENT_TIMEOUT)
        try:
            # If the connection is refused, wait briefly and retry (the listen queue may be full)
            for attempt in range(4):
                try:
                    c.connect()
                    break
                except KVError:
                    if attempt == 3:
                        raise
                    retries[i] += 1
                    time.sleep(0.05)
            barrier.wait(timeout=30)          # wait until everyone is connected
            answers[i] = c.send_command(commands[i])
        except threading.BrokenBarrierError:
            answers[i] = "ERROR barrier"
        except KVError as e:
            answers[i] = f"ERROR {e}"
            barrier.abort()                   # so that the others do not wait forever
        finally:
            c.close()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return answers, sum(retries)


def test_a(port, rep, n=300):
    # Key pattern with 8 characters: r07_k123 (below the 16-character limit)
    commands = [f"SET r{rep:02d}_k{i:03d} v{i}" for i in range(n)]
    t0 = time.perf_counter()
    answers, retries = send_concurrently(port, commands)
    sure = time.perf_counter() - t0

    ok = answers.count(RESP_OK)
    full = answers.count(ERR_FULL)
    other = n - ok - full
    with KVClient(HOST, port) as c:
        stats = c.send_command("STATS")
    passed = (ok == MAX_KEYS and full == n - MAX_KEYS and other == 0 and stats == f"STATS {MAX_KEYS}")
    return passed, f"OK={ok:3d} FULL={full:3d} other={other} {stats:9s} retries={retries} {sure:5.2f}s"


def test_b(port, n=50):
    written_values = [f"value_{i}" for i in range(n)]
    answers, retries = send_concurrently(port, [f"SET shared {d}" for d in written_values])
    ok = answers.count(RESP_OK)
    with KVClient(HOST, port) as c:
        stats = c.send_command("STATS")
        get = c.send_command("GET shared")
    valid_value = get.startswith("VALUE ") and get[len("VALUE "):] in written_values
    passed = (ok == n and stats == "STATS 1" and valid_value)
    return passed, f"OK={ok:2d}/{n} {stats} {get}"


def main():
    parser = argparse.ArgumentParser(description="Concurrency / load test")
    parser.add_argument("--repeat", type=int, default=20, help="number of repetitions (default: 20)")
    parser.add_argument("--port", type=int, default=5100, help="first port; every server uses the next one")
    args = parser.parse_args()

    failed = 0
    for test_name, port_shift in (("A", 0), ("B", args.repeat)):
        print(f"\nTest {test_name}:")
        for rep in range(1, args.repeat + 1):
            port = args.port + port_shift + rep - 1
            proc = start_server(port)
            try:
                passed, summary = test_a(port, rep) if test_name == "A" else test_b(port)
            finally:
                stop_server(proc)
            if not passed:
                failed += 1
            print(f"  {rep:2d}  {'PASSED' if passed else 'FAILED'} {summary}")

    total = 2 * args.repeat
    print(f"\nResult: {total - failed}/{total} passed")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
