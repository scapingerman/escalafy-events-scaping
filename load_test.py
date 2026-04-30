"""Load test for POST /events.

Usage:
    python load_test.py http://localhost:5000 --duration 60 --target-rps 20
"""

from __future__ import annotations

import argparse
import json
import random
import string
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone


def _rand(n: int = 8) -> str:
    return "".join(random.choices(string.ascii_lowercase + string.digits, k=n))


def _make_payload() -> bytes:
    event_types = ["page_view", "add_to_cart", "checkout_start", "checkout_success"]
    return json.dumps(
        {
            "store_id": f"store_{random.randint(1, 5)}",
            "event_type": random.choice(event_types),
            "session_id": f"sess_{_rand()}",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "user_ip": ".".join(str(random.randint(1, 254)) for _ in range(4)),
            "event_object_id": _rand(12),
        }
    ).encode()


def _send(url: str) -> tuple[float, int]:
    """Returns (latency_ms, http_status). Status -1 on network error."""
    req = urllib.request.Request(
        url,
        data=_make_payload(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            resp.read()
            return (time.perf_counter() - t0) * 1000, resp.status
    except urllib.error.HTTPError as exc:
        return (time.perf_counter() - t0) * 1000, exc.code
    except Exception:
        return (time.perf_counter() - t0) * 1000, -1


def _percentile(sorted_values: list[float], p: float) -> float:
    if not sorted_values:
        return 0.0
    idx = max(0, int(p / 100 * len(sorted_values)) - 1)
    return sorted_values[idx]


def main() -> None:
    parser = argparse.ArgumentParser(description="Load test for POST /events")
    parser.add_argument("base_url", help="Base URL, e.g. http://localhost:5000")
    parser.add_argument("--duration", type=int, default=60, help="Test duration in seconds")
    parser.add_argument("--target-rps", type=int, default=20, help="Target requests per second")
    args = parser.parse_args()

    url = f"{args.base_url.rstrip('/')}/events"
    interval = 1.0 / args.target_rps
    max_workers = min(args.target_rps * 4, 500)

    print(f"Target : {url}")
    print(f"RPS    : {args.target_rps}  |  Duration: {args.duration}s  |  Workers: {max_workers}")
    print("Running...", flush=True)

    latencies: list[float] = []
    status_counts: dict[int, int] = {}
    futures = []

    t_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        while time.perf_counter() - t_start < args.duration:
            futures.append(pool.submit(_send, url))
            time.sleep(interval)

        for fut in as_completed(futures):
            lat, status = fut.result()
            latencies.append(lat)
            status_counts[status] = status_counts.get(status, 0) + 1

    elapsed = time.perf_counter() - t_start
    total = len(latencies)
    errors = sum(v for k, v in status_counts.items() if k != 202)
    sorted_lats = sorted(latencies)

    print(f"\n{'─' * 40}")
    print(f"Total requests : {total}")
    print(f"Actual RPS     : {total / elapsed:.1f}")
    print(f"Errors         : {errors}  {status_counts}")
    print(f"p50 latency    : {_percentile(sorted_lats, 50):.1f} ms")
    print(f"p95 latency    : {_percentile(sorted_lats, 95):.1f} ms")
    print(f"p99 latency    : {_percentile(sorted_lats, 99):.1f} ms")
    print(f"Max latency    : {max(sorted_lats):.1f} ms")

    if errors > 0:
        print("\nWARNING: errors detected — pipeline may be saturated")
        sys.exit(1)


if __name__ == "__main__":
    main()
