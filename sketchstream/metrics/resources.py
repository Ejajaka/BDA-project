"""CPU and memory measurement for local runs and Docker containers.

The local benchmark measures the current process with ``psutil``. The Docker
helpers read ``docker stats`` so the Kafka/Flink cluster can be monitored while
the distributed demo is running.
"""
from __future__ import annotations

import json
import re
import shutil
import subprocess
import threading
import time
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional

try:  # optional dependency, declared in requirements.txt
    import psutil
except Exception:  # pragma: no cover - depends on environment
    psutil = None


class ResourceMeasurementError(RuntimeError):
    pass


def _require_psutil():
    if psutil is None:
        raise ResourceMeasurementError(
            "psutil is required for CPU/RAM measurement. "
            "Install it with: pip install psutil"
        )
    return psutil


@dataclass
class ResourceUsage:
    wall_seconds: float = 0.0
    cpu_seconds: float = 0.0
    cpu_percent: float = 0.0
    peak_rss_bytes: int = 0
    start_rss_bytes: int = 0
    end_rss_bytes: int = 0
    samples: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @property
    def peak_rss_mb(self) -> float:
        return self.peak_rss_bytes / (1024.0 * 1024.0)


class ResourceMonitor:
    """Sample process RSS in a background thread and CPU time at start/stop."""

    def __init__(self, interval: float = 0.02) -> None:
        self.interval = max(0.001, float(interval))
        self._proc = None
        self._thread: Optional[threading.Thread] = None
        self._stop: Optional[threading.Event] = None
        self._start_wall = 0.0
        self._start_cpu = 0.0
        self._start_rss = 0
        self._peak_rss = 0
        self._samples = 0

    def start(self) -> "ResourceMonitor":
        ps = _require_psutil()
        self._proc = ps.Process()
        self._start_wall = time.perf_counter()
        self._start_rss = int(self._proc.memory_info().rss)
        self._start_cpu = time.process_time()
        self._peak_rss = self._start_rss
        self._samples = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._sample_loop, daemon=True)
        self._thread.start()
        return self

    def _sample(self) -> None:
        if self._proc is None:
            return
        try:
            rss = int(self._proc.memory_info().rss)
        except Exception:
            return
        self._peak_rss = max(self._peak_rss, rss)
        self._samples += 1

    def _sample_loop(self) -> None:
        assert self._stop is not None
        while not self._stop.wait(self.interval):
            self._sample()

    def stop(self) -> ResourceUsage:
        if self._proc is None or self._stop is None:
            raise RuntimeError("ResourceMonitor.stop() called before start()")
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)
        self._sample()
        end_wall = time.perf_counter()
        end_cpu = time.process_time()
        end_rss = int(self._proc.memory_info().rss)
        wall = max(0.0, end_wall - self._start_wall)
        cpu = max(0.0, end_cpu - self._start_cpu)
        return ResourceUsage(
            wall_seconds=wall,
            cpu_seconds=cpu,
            cpu_percent=(100.0 * cpu / wall) if wall > 0 else 0.0,
            peak_rss_bytes=self._peak_rss,
            start_rss_bytes=self._start_rss,
            end_rss_bytes=end_rss,
            samples=self._samples,
        )

    def __enter__(self) -> "ResourceMonitor":
        return self.start()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


def format_bytes(value: float) -> str:
    value = float(max(0.0, value))
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if value < 1024.0 or unit == "TB":
            return f"{value:.1f} {unit}"
        value /= 1024.0
    return f"{value:.1f} TB"


def docker_available() -> bool:
    return shutil.which("docker") is not None


def docker_containers(prefix: Optional[str] = "sketchstream") -> List[str]:
    if not docker_available():
        return []
    try:
        result = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=30,
        )
    except Exception:
        return []
    if result.returncode != 0:
        return []
    names = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if prefix:
        names = [name for name in names if prefix in name]
    return names


def docker_stats(containers: List[str]) -> List[Dict[str, Any]]:
    if not containers or not docker_available():
        return []
    command = [
        "docker",
        "stats",
        "--no-stream",
        "--format",
        "{{json .}}",
        *containers,
    ]
    try:
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=90
        )
    except Exception:
        return []
    if result.returncode != 0:
        return []
    rows: List[Dict[str, Any]] = []
    for line in result.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


_SIZE_RE = re.compile(r"\s*([0-9.]+)\s*([KMGTPE]?i?B)", re.IGNORECASE)
_SIZE_MULTIPLIERS = {
    "B": 1,
    "KB": 1024,
    "KIB": 1024,
    "MB": 1024**2,
    "MIB": 1024**2,
    "GB": 1024**3,
    "GIB": 1024**3,
    "TB": 1024**4,
    "TIB": 1024**4,
}


def parse_docker_size(value: Any) -> int:
    if value is None:
        return 0
    match = _SIZE_RE.match(str(value))
    if not match:
        return 0
    number = float(match.group(1))
    unit = match.group(2).upper()
    return int(number * _SIZE_MULTIPLIERS.get(unit, 1))


def parse_docker_mem_usage(value: Any) -> int:
    """Parse ``"123.4MiB / 7.7GiB"`` and return the used bytes."""
    if value is None:
        return 0
    return parse_docker_size(str(value).split("/")[0].strip())


def parse_docker_percent(value: Any) -> float:
    if value is None:
        return 0.0
    try:
        return float(str(value).strip().rstrip("%"))
    except ValueError:
        return 0.0


__all__ = [
    "ResourceMeasurementError",
    "ResourceUsage",
    "ResourceMonitor",
    "format_bytes",
    "docker_available",
    "docker_containers",
    "docker_stats",
    "parse_docker_size",
    "parse_docker_mem_usage",
    "parse_docker_percent",
]
