from __future__ import annotations

import argparse
import logging
import statistics
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from prefect_flow_examples.benchmark_flows import (
    FLOW_BY_NAME,
    build_task_graph,
    calculate_queue_waits,
    find_critical_path,
    format_percent,
    format_seconds,
    read_flow_run_by_name,
    seconds_between,
    timedelta_seconds,
    wait_for_task_runs,
)
from prefect_flow_examples.flows import build_task_runner
from prefect_flow_examples.graph_scheduler import WEIGHT_SCENARIOS


GRAPH_LABELS = {
    "deep": "Deep DAG",
    "wide": "Wide DAG",
    "combined": "Combined DAG",
    "fan_in": "Fan-in DAG",
}

METHODS = {
    "fifo": "FIFO",
    "downstream": "Downstream",
    "weighted": "Weighted Scheduler",
}


@dataclass(frozen=True)
class TaskRunLog:
    task_name: str
    ready_time: Optional[datetime]
    start_time: Optional[datetime]
    end_time: Optional[datetime]


@dataclass(frozen=True)
class SchedulerRunMetrics:
    total_task_time_seconds: float
    average_queue_wait_seconds: float
    critical_path_queue_wait_seconds: float
    executor_idle_share: float
    task_start_order: list[str]
    task_logs: list[TaskRunLog]


@dataclass(frozen=True)
class SchedulerMethodSummary:
    method_key: str
    label: str
    runs: int
    total_task_time_avg: float
    average_queue_wait_avg: float
    critical_path_queue_wait_avg: float
    executor_idle_share_avg: float


def method_coefficients(method_key: str) -> dict[str, float]:
    if method_key == "weighted":
        coefficients = WEIGHT_SCENARIOS["downstream_focus"]
    else:
        coefficients = WEIGHT_SCENARIOS["equal"]
    return {
        "alpha": coefficients.alpha,
        "beta": coefficients.beta,
        "gamma": coefficients.gamma,
        "delta": coefficients.delta,
    }


def build_parameters(args: argparse.Namespace, flow_name: str, method_key: str) -> dict[str, Any]:
    common = {
        "delay_seconds": args.delay_seconds,
        "jitter_seconds": args.jitter_seconds,
        "cpu_rounds": args.cpu_rounds,
        "payload_size": args.payload_size,
        "scheduler_parallelism": args.parallelism,
        "scheduler_strategy": method_key,
        **method_coefficients(method_key),
    }
    if flow_name == "deep":
        return {**common, "depth": args.depth}
    if flow_name == "wide":
        return {**common, "width": args.width}
    if flow_name == "combined":
        return {**common, "layers": args.layers, "width": args.width}
    return {**common, "width": args.width}


def calculate_ready_times(graph, flow_run) -> dict[str, Optional[datetime]]:
    ready_times: dict[str, Optional[datetime]] = {}
    for node in graph.nodes:
        upstream_end_times = [
            graph.nodes[upstream]["end_time"]
            for upstream in graph.predecessors(node)
            if graph.nodes[upstream]["end_time"] is not None
        ]
        ready_times[node] = max(upstream_end_times) if upstream_end_times else flow_run.start_time
    return ready_times


def calculate_run_metrics(flow_run_name: str, workers: int) -> SchedulerRunMetrics:
    flow_run = read_flow_run_by_name(flow_run_name)
    task_runs = wait_for_task_runs(str(flow_run.id))
    graph = build_task_graph(task_runs)
    queue_waits = calculate_queue_waits(graph, flow_run)
    critical_path = find_critical_path(graph)
    ready_times = calculate_ready_times(graph, flow_run)

    start_times = [task_run.start_time for task_run in task_runs if task_run.start_time]
    end_times = [task_run.end_time for task_run in task_runs if task_run.end_time]
    total_task_time = seconds_between(min(start_times), max(end_times)) if start_times and end_times else 0.0

    task_duration_sum = sum(timedelta_seconds(task_run.total_run_time) for task_run in task_runs)
    executor_capacity = workers * total_task_time
    idle_share = 1 - task_duration_sum / executor_capacity if executor_capacity else 0.0

    critical_wait_sum = sum(queue_waits[node] for node in critical_path)
    critical_wait = critical_wait_sum / len(critical_path) if critical_path else 0.0

    task_run_by_id = {str(task_run.id): task_run for task_run in task_runs}
    task_start_order = [
        task_run.name
        for task_run in sorted(
            task_runs,
            key=lambda task_run: task_run.start_time.timestamp()
            if task_run.start_time
            else float("inf"),
        )
    ]
    task_logs = [
        TaskRunLog(
            task_name=task_run.name,
            ready_time=ready_times.get(task_run_id),
            start_time=task_run.start_time,
            end_time=task_run.end_time,
        )
        for task_run_id, task_run in task_run_by_id.items()
    ]

    return SchedulerRunMetrics(
        total_task_time_seconds=total_task_time,
        average_queue_wait_seconds=statistics.fmean(queue_waits.values()) if queue_waits else 0.0,
        critical_path_queue_wait_seconds=critical_wait,
        executor_idle_share=max(min(idle_share, 1.0), 0.0),
        task_start_order=task_start_order,
        task_logs=task_logs,
    )


def run_once(
    flow_name: str,
    method_key: str,
    run_number: int,
    args: argparse.Namespace,
    benchmark_id: str,
) -> SchedulerRunMetrics:
    flow_fn = FLOW_BY_NAME[flow_name]
    flow_run_name = f"sched-{benchmark_id}-{flow_name}-{method_key}-{run_number:03d}"
    selected_flow = flow_fn.with_options(
        flow_run_name=flow_run_name,
        task_runner=build_task_runner(args.execution_mode, max_workers=args.workers),
    )
    selected_flow(
        execution_mode=args.execution_mode,
        **build_parameters(args, flow_name, method_key),
    )
    return calculate_run_metrics(flow_run_name, workers=args.workers)


def summarize_method(method_key: str, run_metrics: list[SchedulerRunMetrics]) -> SchedulerMethodSummary:
    return SchedulerMethodSummary(
        method_key=method_key,
        label=METHODS[method_key],
        runs=len(run_metrics),
        total_task_time_avg=statistics.fmean(
            metric.total_task_time_seconds for metric in run_metrics
        ),
        average_queue_wait_avg=statistics.fmean(
            metric.average_queue_wait_seconds for metric in run_metrics
        ),
        critical_path_queue_wait_avg=statistics.fmean(
            metric.critical_path_queue_wait_seconds for metric in run_metrics
        ),
        executor_idle_share_avg=statistics.fmean(
            metric.executor_idle_share for metric in run_metrics
        ),
    )


def print_graph_table(flow_name: str, summaries: list[SchedulerMethodSummary]) -> None:
    print("\n" + "=" * 78)
    print(f"Тип графа: {GRAPH_LABELS[flow_name]}")
    print("=" * 78)

    headers = ["Method", "T_total avg", "T_wait avg", "T_crit avg", "IdleRate avg"]
    rows = [
        [
            summary.label,
            format_seconds(summary.total_task_time_avg),
            format_seconds(summary.average_queue_wait_avg),
            format_seconds(summary.critical_path_queue_wait_avg),
            format_percent(summary.executor_idle_share_avg),
        ]
        for summary in summaries
    ]
    widths = [
        max(len(row[index]) for row in [headers, *rows])
        for index in range(len(headers))
    ]
    print(" | ".join(header.ljust(widths[index]) for index, header in enumerate(headers)))
    print("-+-".join("-" * width for width in widths))
    for row in rows:
        print(" | ".join(value.ljust(widths[index]) for index, value in enumerate(row)))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compare FIFO, downstream, and weighted ready-queue scheduling methods."
    )
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument(
        "--flows",
        nargs="+",
        choices=FLOW_BY_NAME.keys(),
        default=list(FLOW_BY_NAME.keys()),
    )
    parser.add_argument(
        "--methods",
        nargs="+",
        choices=METHODS.keys(),
        default=list(METHODS.keys()),
    )
    parser.add_argument(
        "--execution-mode",
        choices=["threaded", "process", "dask"],
        default="threaded",
    )
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--parallelism", type=int, default=4)
    parser.add_argument("--depth", type=int, default=8)
    parser.add_argument("--width", type=int, default=12)
    parser.add_argument("--layers", type=int, default=4)
    parser.add_argument("--delay-seconds", type=float, default=0.25)
    parser.add_argument("--jitter-seconds", type=float, default=0.15)
    parser.add_argument("--cpu-rounds", type=int, default=20_000)
    parser.add_argument("--payload-size", type=int, default=250)
    parser.add_argument(
        "--show-prefect-logs",
        action="store_true",
        help="Print Prefect flow/task logs during scheduler benchmark runs.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if not args.show_prefect_logs:
        logging.getLogger("prefect").setLevel(logging.WARNING)

    benchmark_id = uuid.uuid4().hex[:8]
    all_run_logs: dict[str, dict[str, list[SchedulerRunMetrics]]] = {}
    print(
        "Scheduler benchmark parameters: "
        f"runs={args.runs}, workers={args.workers}, parallelism={args.parallelism}, "
        f"execution_mode={args.execution_mode}, benchmark_id={benchmark_id}",
        flush=True,
    )

    for flow_name in args.flows:
        all_run_logs[flow_name] = {}
        summaries: list[SchedulerMethodSummary] = []
        for method_key in args.methods:
            print(
                f"\nRunning {GRAPH_LABELS[flow_name]} / {METHODS[method_key]} "
                f"({args.runs} runs)...",
                flush=True,
            )
            run_metrics: list[SchedulerRunMetrics] = []
            for run_number in range(1, args.runs + 1):
                metrics = run_once(
                    flow_name=flow_name,
                    method_key=method_key,
                    run_number=run_number,
                    args=args,
                    benchmark_id=benchmark_id,
                )
                run_metrics.append(metrics)
                print(
                    f"  {run_number:03d}/{args.runs}: "
                    f"T_total={format_seconds(metrics.total_task_time_seconds)}, "
                    f"T_wait={format_seconds(metrics.average_queue_wait_seconds)}, "
                    f"T_crit={format_seconds(metrics.critical_path_queue_wait_seconds)}, "
                    f"idle={format_percent(metrics.executor_idle_share)}",
                    flush=True,
                )
            all_run_logs[flow_name][method_key] = run_metrics
            summaries.append(summarize_method(method_key, run_metrics))

        print_graph_table(flow_name, summaries)

    # Keep all_run_logs in memory until process exit for debugger/inspection use.
    _ = all_run_logs


if __name__ == "__main__":
    main()
