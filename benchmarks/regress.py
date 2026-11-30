"""Compare two pygrpc-native builds on the same machine.

Usage: python benchmarks/regress.py --base PYTHON --head PYTHON
           [--rounds N] [--json FILE] [--summary FILE]

Each PYTHON is an interpreter with one build installed. The clients run on
this interpreter, so both builds face the same grpcio client.

For every scenario, each round starts a fresh server per build, in random
order, and records server CPU time and voluntary context switches per call
over a fixed number of calls. A scenario regresses when the median head/base
ratio is over its threshold and head is worse in all but at most one round.
A change past half the threshold in that many rounds is reported as suspect.
"""

import argparse
import asyncio
import glob
import json
import os
import random
import socket
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import NamedTuple, Optional

UNARY = "/bench.Echo/Unary"
STREAM = "/bench.Echo/Stream"
MIB = 1 << 20
CLIENT_PROCS = 2
CLIENT_THREADS = 4
WARMUP_CALLS = 50


class Scenario(NamedTuple):
    kind: str
    method: str
    calls: int  # per client thread
    request: int = 64
    response: Optional[int] = None  # None echoes the request
    messages: int = 16  # per stream
    judge_switches: bool = True
    cpu_threshold: float = 0.10


# The large-message ones cover framing and copying, which 64-byte calls hardly
# exercise. Their responses are made once and reused, so the server doesn't
# allocate a MiB per call itself. Their context switches are shown but not
# judged: most are the server waiting for the client, so they go up when the
# server gets faster.
SCENARIOS = {
    "low-level unary": Scenario("lowlevel", UNARY, 1500),
    "server() unary": Scenario("sync", UNARY, 1500),
    "aio.server() unary": Scenario("aio", UNARY, 1500),
    "server() stream": Scenario("sync", STREAM, 300),
    "aio.server() stream": Scenario("aio", STREAM, 300),
    "low-level 1 MiB request": Scenario(
        "lowlevel", UNARY, 200, MIB, 64, judge_switches=False
    ),
    "low-level 1 MiB response": Scenario(
        "lowlevel", UNARY, 200, 64, MIB, judge_switches=False
    ),
    "server() 1 MiB stream": Scenario(
        "sync", STREAM, 100, 64, MIB, 4, judge_switches=False, cpu_threshold=0.25
    ),
}

# Smallest change reported as a regression or an improvement: twice the
# largest change seen in 20 runs comparing a build with itself on GitHub's
# runners (4.6% CPU, 3.3% switches), and at least 10% for CPU. For the 1 MiB
# scenarios, 5 such runs gave 2.8% (request), 3.0% (response) and 11.0%
# (stream), hence the stream's own CPU threshold.
THRESHOLDS = {"vcs": 0.07}
METRICS = {"cpu_us": "CPU µs/call", "vcs": "context switches/call"}


def serve(kind: str, port: int, response: Optional[int], messages: int) -> None:
    import grpc

    target = f"127.0.0.1:{port}"
    data = b"x" * response if response is not None else None
    if kind == "lowlevel":
        from pygrpc_native import EVENT_CALL, NativeGrpcFront

        front = NativeGrpcFront(target, [(UNARY, False)])
        front.start()
        print("ready", flush=True)
        while (events := front.recv_batch(256)) is not None:
            for event, call_id, _, payload, _ in events:
                if event == EVENT_CALL:
                    front.respond(call_id, payload if data is None else data)
        return

    if kind == "aio":
        import pygrpc_native.aio

        async def unary(request, context):
            return request if data is None else data

        async def stream(request, context):
            for _ in range(messages):
                yield request if data is None else data

        async def main() -> None:
            server = pygrpc_native.aio.server()
            server.add_registered_method_handlers(
                "bench.Echo", _handlers(grpc, unary, stream)
            )
            server.add_insecure_port(target)
            await server.start()
            print("ready", flush=True)
            await server.wait_for_termination()

        asyncio.run(main())
        return

    import pygrpc_native

    def sync_unary(request, context):
        return request if data is None else data

    def sync_stream(request, context):
        for _ in range(messages):
            yield request if data is None else data

    server = pygrpc_native.server(ThreadPoolExecutor(8))
    server.add_registered_method_handlers(
        "bench.Echo", _handlers(grpc, sync_unary, sync_stream)
    )
    server.add_insecure_port(target)
    server.start()
    print("ready", flush=True)
    server.wait_for_termination()


def _handlers(grpc, unary, stream):
    return {
        "Unary": grpc.unary_unary_rpc_method_handler(unary),
        "Stream": grpc.unary_stream_rpc_method_handler(stream),
    }


def client(method: str, port: int, calls: int, threads: int, size: int) -> None:
    import grpc

    payload = b"x" * size
    channels = [grpc.insecure_channel(f"127.0.0.1:{port}") for _ in range(threads)]
    for channel in channels:
        grpc.channel_ready_future(channel).result(30)
    if method == STREAM:
        rpcs = [ch.unary_stream(method) for ch in channels]

        def call(rpc):
            for _ in rpc(payload):
                pass
    else:
        rpcs = [ch.unary_unary(method) for ch in channels]

        def call(rpc):
            rpc(payload)

    def run(rpc, n):
        for _ in range(n):
            call(rpc)

    for rpc in rpcs:
        run(rpc, WARMUP_CALLS)
    print("warm", flush=True)
    sys.stdin.readline()
    workers = [threading.Thread(target=run, args=(rpc, calls)) for rpc in rpcs]
    for w in workers:
        w.start()
    for w in workers:
        w.join()
    print("done", flush=True)


def _cpu_seconds(pid: int) -> float:
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def _voluntary_switches(pid: int) -> int:
    # Summed over threads: /proc/<pid>/status only counts the main thread.
    total = 0
    for path in glob.glob(f"/proc/{pid}/task/*/status"):
        try:
            with open(path) as f:
                for line in f:
                    if line.startswith("voluntary_ctxt_switches"):
                        total += int(line.split()[1])
        except FileNotFoundError:
            pass
    return total


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def measure(python: str, scenario: str) -> dict:
    sc = SCENARIOS[scenario]
    port = _free_port()
    response = "echo" if sc.response is None else str(sc.response)
    server = subprocess.Popen(
        [python, __file__, "serve", sc.kind, str(port), response, str(sc.messages)],
        stdout=subprocess.PIPE,
        text=True,
    )
    clients = []
    try:
        line = _readline(server.stdout, 60)
        if line != "ready":
            raise RuntimeError(f"{python}: server for {scenario} didn't start")
        clients = [
            subprocess.Popen(
                [sys.executable, __file__, "client", sc.method]
                + [str(port), str(sc.calls), str(CLIENT_THREADS), str(sc.request)],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            for _ in range(CLIENT_PROCS)
        ]
        for c in clients:
            if _readline(c.stdout, 60) != "warm":
                raise RuntimeError(f"{python}: client for {scenario} didn't warm up")
        cpu0, vcs0 = _cpu_seconds(server.pid), _voluntary_switches(server.pid)
        for c in clients:
            c.stdin.write("go\n")
            c.stdin.flush()
        for c in clients:
            if _readline(c.stdout, 300) != "done":
                raise RuntimeError(f"{python}: client for {scenario} didn't finish")
        cpu1, vcs1 = _cpu_seconds(server.pid), _voluntary_switches(server.pid)
    finally:
        for p in [*clients, server]:
            p.kill()
            p.wait()
    total = CLIENT_PROCS * CLIENT_THREADS * sc.calls
    return {"cpu_us": (cpu1 - cpu0) / total * 1e6, "vcs": (vcs1 - vcs0) / total}


def _readline(stream, timeout: float) -> str:
    result: list[str] = []
    reader = threading.Thread(target=lambda: result.append(stream.readline()))
    reader.daemon = True
    reader.start()
    reader.join(timeout)
    return result[0].strip() if result else ""


def verdict(ratios: list[float], threshold: float) -> str:
    median = statistics.median(ratios)
    worse = sum(r > 1 for r in ratios)
    better = sum(r < 1 for r in ratios)
    agree = len(ratios) - 1
    if median > 1 + threshold:
        return "regression" if worse >= agree else "suspect"
    if median < 1 - threshold:
        return "improvement" if better >= agree else "suspect"
    if worse >= agree and median > 1 + threshold / 2:
        return "suspect"
    return "no change"


def compare(base: str, head: str, rounds: int, seed: int) -> dict:
    rng = random.Random(seed)
    results = {}
    for scenario in SCENARIOS:
        runs: dict[str, list[dict]] = {"base": [], "head": []}
        for _ in range(rounds):
            order = [("base", base), ("head", head)]
            rng.shuffle(order)
            for name, python in order:
                runs[name].append(measure(python, scenario))
        metrics = {}
        for metric in METRICS:
            b = [r[metric] for r in runs["base"]]
            h = [r[metric] for r in runs["head"]]
            ratios = [y / x if x else float("inf") for x, y in zip(b, h)]
            metrics[metric] = {
                "base": statistics.median(b),
                "head": statistics.median(h),
                "change": statistics.median(ratios) - 1,
                "worse": sum(r > 1 for r in ratios),
                "verdict": (
                    verdict(
                        ratios,
                        SCENARIOS[scenario].cpu_threshold
                        if metric == "cpu_us"
                        else THRESHOLDS[metric],
                    )
                    if metric == "cpu_us" or SCENARIOS[scenario].judge_switches
                    else "not judged"
                ),
                "base_runs": b,
                "head_runs": h,
            }
        results[scenario] = metrics
        print(f"{scenario}: done", file=sys.stderr, flush=True)
    return results


def _environment() -> dict:
    model = ""
    try:
        with open("/proc/cpuinfo") as f:
            model = next(
                (line.split(":", 1)[1].strip() for line in f if "model name" in line),
                "",
            )
    except OSError:
        pass
    import grpc

    return {
        "cpu": model,
        "cpus": os.cpu_count(),
        "grpcio": grpc.__version__,
        "load": f"{CLIENT_PROCS} client processes x {CLIENT_THREADS} channels",
    }


def summary(results: dict, env: dict, rounds: int) -> str:
    lines = [
        "## Server cost per call, base vs head",
        "",
        f"{rounds} rounds in random order on one runner ({env['cpus']} CPUs, "
        f"{env['cpu']}), {env['load']}, grpcio {env['grpcio']}.",
        "",
        "| Scenario | Metric | Base | Head | Change | Head worse | Verdict |",
        "|:--|:--|--:|--:|--:|--:|:--|",
    ]
    for scenario, metrics in results.items():
        for metric, m in metrics.items():
            lines.append(
                f"| {scenario} | {METRICS[metric]} | {m['base']:.2f} | {m['head']:.2f} "
                f"| {m['change']:+.1%} | {m['worse']}/{rounds} | {m['verdict']} |"
            )
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", required=True)
    parser.add_argument("--head", required=True)
    parser.add_argument("--rounds", type=int, default=10)
    parser.add_argument("--seed", type=int, default=int(time.time()))
    parser.add_argument("--json")
    parser.add_argument("--summary")
    args = parser.parse_args()

    env = _environment()
    results = compare(args.base, args.head, args.rounds, args.seed)
    text = summary(results, env, args.rounds)
    print(text)
    if args.summary:
        with open(args.summary, "a") as f:
            f.write(text)
    if args.json:
        with open(args.json, "w") as f:
            json.dump({"environment": env, "seed": args.seed, "results": results}, f)
    if os.environ.get("GITHUB_ACTIONS"):
        for scenario, metrics in results.items():
            for metric, m in metrics.items():
                if m["verdict"] in ("regression", "suspect"):
                    print(
                        f"::warning title=Performance::{scenario}: {METRICS[metric]} "
                        f"{m['change']:+.1%} ({m['verdict']})"
                    )


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "serve":
        response = None if sys.argv[4] == "echo" else int(sys.argv[4])
        serve(sys.argv[2], int(sys.argv[3]), response, int(sys.argv[5]))
    elif len(sys.argv) > 1 and sys.argv[1] == "client":
        args = [int(a) for a in sys.argv[3:7]]
        client(sys.argv[2], *args)
    else:
        main()
