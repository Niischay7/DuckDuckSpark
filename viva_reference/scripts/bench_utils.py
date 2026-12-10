# AI-ASSISTED: A5, A9 (see ai/ai_usage.md)

import csv
import os
import platform
import signal
import statistics
import time

STUDENT_ID = "2023352"

MACHINE_CONFIG = {
    "os": "macOS 26.5.1",
    "cpu_model": "Apple M5",
    "cpu_base_ghz": "NA",
    "cpu_physical_cores": 10,
    "cpu_logical_processors": 10,
    "ram_gb": 16,
    "storage_size_gb": 512,
    "storage_type": "NVMe SSD",
    "gpu_model": "Apple M5 integrated GPU (8-core)",
    "gpu_clock_mhz": "NA",
    "gpu_memory_gb": "NA",
}

TIMINGS_CSV_COLUMNS = [
    "student_id", "system", "task", "condition", "dataset_rows", "input_format",
    "input_mb", "run_number", "time_seconds", "status",
    "os", "cpu_model", "cpu_base_ghz", "cpu_physical_cores", "cpu_logical_processors",
    "ram_gb", "storage_size_gb", "storage_type", "gpu_model", "gpu_clock_mhz",
    "gpu_memory_gb", "python_version", "tool_version",
]

TIMINGS_CSV_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "results", "timings.csv"
)

ERRORS_TXT_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "results", "errors.txt"
)


def python_version():
    return platform.python_version()


def input_mb(path):
    return round(os.path.getsize(path) / (1024 * 1024), 2)


def median(times):
    return statistics.median(times)


def append_timing_row(
    system, task, condition, dataset_rows, input_format, input_mb_value,
    run_number, time_seconds, status, tool_version,
):
    row = {
        "student_id": STUDENT_ID,
        "system": system,
        "task": task,
        "condition": condition,
        "dataset_rows": dataset_rows,
        "input_format": input_format,
        "input_mb": input_mb_value,
        "run_number": run_number,
        "time_seconds": round(time_seconds, 4) if isinstance(time_seconds, float) else time_seconds,
        "status": status,
        "python_version": python_version(),
        "tool_version": tool_version,
        **MACHINE_CONFIG,
    }
    write_header = not os.path.exists(TIMINGS_CSV_PATH) or os.path.getsize(TIMINGS_CSV_PATH) == 0
    with open(TIMINGS_CSV_PATH, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=TIMINGS_CSV_COLUMNS)
        if write_header:
            writer.writeheader()
        writer.writerow(row)


def log_error(system, task, condition, run_number, exc):
    line = (
        f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] system={system} task={task} "
        f"condition={condition} run_number={run_number} "
        f"error={type(exc).__name__}: {exc}\n"
    )
    with open(ERRORS_TXT_PATH, "a") as f:
        f.write(line)


class RunTimeoutError(Exception):
    pass


def _alarm_handler(signum, frame):
    raise RunTimeoutError()


def run_with_timeout(fn, timeout_seconds=900):
    old_handler = signal.signal(signal.SIGALRM, _alarm_handler)
    signal.alarm(timeout_seconds)
    try:
        start = time.perf_counter()
        result = fn()
        elapsed = time.perf_counter() - start
        return elapsed, result
    except RunTimeoutError:
        return None, None
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, old_handler)


def timed_runs_with_timeout_logging(
    fn, system, task, condition, dataset_rows, input_format, input_mb_value,
    tool_version, warmup=1, measured=3, timeout_seconds=900,
):
    try:
        warmup_elapsed, _ = run_with_timeout(fn, timeout_seconds)
    except Exception as exc:
        log_error(system, task, condition, 0, exc)
        append_timing_row(
            system=system, task=task, condition=condition, dataset_rows=dataset_rows,
            input_format=input_format, input_mb_value=input_mb_value, run_number=0,
            time_seconds=None, status="ERROR", tool_version=tool_version,
        )
        return []

    if warmup_elapsed is None:
        append_timing_row(
            system=system, task=task, condition=condition, dataset_rows=dataset_rows,
            input_format=input_format, input_mb_value=input_mb_value, run_number=1,
            time_seconds=timeout_seconds, status="TIMEOUT_900", tool_version=tool_version,
        )
        return []

    times = []
    for i in range(1, measured + 1):
        try:
            elapsed, _ = run_with_timeout(fn, timeout_seconds)
        except Exception as exc:
            log_error(system, task, condition, i, exc)
            append_timing_row(
                system=system, task=task, condition=condition, dataset_rows=dataset_rows,
                input_format=input_format, input_mb_value=input_mb_value, run_number=i,
                time_seconds=None, status="ERROR", tool_version=tool_version,
            )
            break
        if elapsed is None:
            append_timing_row(
                system=system, task=task, condition=condition, dataset_rows=dataset_rows,
                input_format=input_format, input_mb_value=input_mb_value, run_number=i,
                time_seconds=timeout_seconds, status="TIMEOUT_900", tool_version=tool_version,
            )
            break
        times.append(elapsed)
        append_timing_row(
            system=system, task=task, condition=condition, dataset_rows=dataset_rows,
            input_format=input_format, input_mb_value=input_mb_value, run_number=i,
            time_seconds=elapsed, status="OK", tool_version=tool_version,
        )
    return times


def timed_runs(fn, warmup=1, measured=3):
    for _ in range(warmup):
        fn()

    times = []
    result = None
    for _ in range(measured):
        start = time.perf_counter()
        result = fn()
        times.append(time.perf_counter() - start)
    return times, result
