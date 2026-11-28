"""
Runs all 4 load-test profiles (baseline, ramp, spike, soak) using:
1. Real Locust headless load against a live uvicorn FastAPI server
2. In-memory StreamProcessor + fakeredis + ONNX micro-batch profile
Saves each run under reports/load/<profile>/ with command, commit SHA, hardware/versions, CSVs, and summary JSON.
"""

import csv
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
import urllib.request

from loadgen.kafka_load import run_in_memory_stream_benchmark

PROFILES = {
    "baseline": {"users": 5, "spawn_rate": 5, "run_time": "6s", "kafka_events": 300, "zipf_alpha": 1.0},
    "ramp": {"users": 20, "spawn_rate": 4, "run_time": "8s", "kafka_events": 600, "zipf_alpha": 1.2},
    "spike": {"users": 40, "spawn_rate": 40, "run_time": "6s", "kafka_events": 800, "zipf_alpha": 1.5},
    "soak": {"users": 15, "spawn_rate": 5, "run_time": "12s", "kafka_events": 1200, "zipf_alpha": 1.2},
}


def _git_sha() -> str:
    try:
        return subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], text=True).strip()
    except Exception:
        return "unknown"


def _hardware_info() -> dict:
    mem_bytes = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") if hasattr(os, "sysconf") else 0
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
        "ram_gb": round(mem_bytes / (1024**3), 2) if mem_bytes else None,
        "python_version": platform.python_version(),
    }


def _wait_for_api(url: str, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2.0) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError(f"API did not become healthy at {url}")


def _parse_locust_csv(stats_csv: Path) -> dict:
    with open(stats_csv, "r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for row in rows:
        if row.get("Name") == "Aggregated":
            return {
                "requests": int(float(row.get("Request Count", 0))),
                "failures": int(float(row.get("Failure Count", 0))),
                "rps": round(float(row.get("Requests/s", 0.0)), 2),
                "p50_ms": round(float(row.get("50%", 0.0)), 2),
                "p95_ms": round(float(row.get("95%", 0.0)), 2),
                "p99_ms": round(float(row.get("99%", 0.0)), 2),
                "avg_ms": round(float(row.get("Average Response Time", 0.0)), 2),
            }
    return {}


def main() -> None:
    out_root = Path("reports/load")
    out_root.mkdir(parents=True, exist_ok=True)
    port = 18000
    base_url = f"http://127.0.0.1:{port}"

    env = dict(os.environ)
    env["LOG_LEVEL"] = "WARNING"
    server_proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(port)],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    try:
        _wait_for_api(f"{base_url}/health")
        all_summaries = {}

        for name, cfg in PROFILES.items():
            run_dir = out_root / name
            run_dir.mkdir(parents=True, exist_ok=True)
            csv_prefix = run_dir / "locust"

            locust_cmd = [
                sys.executable,
                "-m",
                "locust",
                "-f",
                "loadgen/locustfile.py",
                "--headless",
                "--host",
                base_url,
                "-u",
                str(cfg["users"]),
                "-r",
                str(cfg["spawn_rate"]),
                "-t",
                cfg["run_time"],
                "--csv",
                str(csv_prefix),
                "--only-summary",
            ]
            (run_dir / "command.txt").write_text(" ".join(locust_cmd) + "\n")
            subprocess.run(locust_cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

            rest_stats = _parse_locust_csv(run_dir / "locust_stats.csv")
            stream_stats = run_in_memory_stream_benchmark(
                num_events=cfg["kafka_events"],
                zipf_alpha=cfg["zipf_alpha"],
            )

            summary = {
                "profile": name,
                "config": cfg,
                "commit_sha": _git_sha(),
                "hardware": _hardware_info(),
                "rest_locust": rest_stats,
                "stream_processor": stream_stats,
            }
            (run_dir / "summary.json").write_text(json.dumps(summary, indent=2))
            all_summaries[name] = summary
            print(
                f"✅ Profile '{name}': REST p99={rest_stats.get('p99_ms')}ms | "
                f"Stream p99={stream_stats.get('per_event_p99_ms')}ms"
            )

        (out_root / "all_profiles_summary.json").write_text(json.dumps(all_summaries, indent=2))
    finally:
        server_proc.terminate()
        server_proc.wait(timeout=10)


if __name__ == "__main__":
    main()
