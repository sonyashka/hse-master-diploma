from __future__ import annotations

import argparse
import logging
import statistics
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Optional

import networkx as nx
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import (
    FlowRunFilter,
    FlowRunFilterId,
    FlowRunFilterName,
)
from prefect.client.schemas.objects import FlowRun, TaskRun
from prefect.client.schemas.sorting import FlowRunSort, TaskRunSort

from prefect_flow_examples.flows import (
    build_task_runner,
    combined_flow,
    deep_flow,
    fan_in_flow,
    wide_flow,
)


FLOW_BY_NAME = {
    "deep": deep_flow,
    "wide": wide_flow,
    "combined": combined_flow,
    "fan_in": fan_in_flow,
}


@dataclass(frozen=True)
class RunMetrics:
    flow_name: str
    flow_run_id: str
    total_flow_time_seconds: float
    average_queue_wait_seconds: float
    critical_path_queue_wait_seconds: float
    executor_idle_share: float
    task_count: int
    critical_path_length: int


@dataclass(frozen=True)
class SummaryMetrics:
    flow_name: str
    runs: int
    task_count_mean: float
    critical_path_length_mean: float
    total_flow_time_mean: float
    total_flow_time_stdev: float
    average_queue_wait_mean: float
    critical_path_queue_wait_mean: float
    executor_idle_share_mean: float


def seconds_between(start: Optional[datetime], end: Optional[datetime]) -> float:
    if start is None or end is None:
        return 0.0
    return max((end - start).total_seconds(), 0.0)


def timedelta_seconds(value: Any) -> float:
    if isinstance(value, timedelta):
        return max(value.total_seconds(), 0.0)
    return 0.0


def flatten_task_inputs(value: Any) -> Iterable[Any]:
    if isinstance(value, dict):
        for item in value.values():
            yield from flatten_task_inputs(item)
    elif isinstance(value, (list, tuple, set)):
        for item in value:
            yield from flatten_task_inputs(item)
    else:
        yield value


def extract_upstream_task_run_ids(task_run: TaskRun) -> set[str]:
    upstream_ids: set[str] = set()
    for item in flatten_task_inputs(task_run.task_inputs):
        input_type = getattr(item, "input_type", None)
        task_run_id = getattr(item, "id", None)
        if input_type == "task_run" and task_run_id is not None:
            upstream_ids.add(str(task_run_id))
    return upstream_ids


def build_task_graph(task_runs: list[TaskRun]) -> nx.DiGraph:
    task_run_by_id = {str(task_run.id): task_run for task_run in task_runs}
    graph = nx.DiGraph()

    for task_run_id, task_run in task_run_by_id.items():
        graph.add_node(
            task_run_id,
            name=task_run.name,
            duration=seconds_between(task_run.start_time, task_run.end_time),
            start_time=task_run.start_time,
            end_time=task_run.end_time,
        )

    for task_run_id, task_run in task_run_by_id.items():
        for upstream_id in extract_upstream_task_run_ids(task_run):
            if upstream_id in task_run_by_id:
                graph.add_edge(upstream_id, task_run_id)

    return graph


def find_critical_path(graph: nx.DiGraph) -> list[str]:
    if graph.number_of_nodes() == 0:
        return []

    distances: dict[str, float] = {}
    predecessor: dict[str, Optional[str]] = {}

    for node in nx.topological_sort(graph):
        duration = graph.nodes[node]["duration"]
        candidates = [
            (distances[upstream] + duration, upstream)
            for upstream in graph.predecessors(node)
        ]
        if candidates:
            distances[node], predecessor[node] = max(candidates, key=lambda item: item[0])
        else:
            distances[node], predecessor[node] = duration, None

    end_node = max(distances, key=distances.get)
    path = [end_node]
    while predecessor[path[-1]] is not None:
        path.append(predecessor[path[-1]])
    path.reverse()
    return path


def calculate_queue_waits(graph: nx.DiGraph, flow_run: FlowRun) -> dict[str, float]:
    waits: dict[str, float] = {}
    for node in graph.nodes:
        start_time = graph.nodes[node]["start_time"]
        upstream_end_times = [
            graph.nodes[upstream]["end_time"]
            for upstream in graph.predecessors(node)
            if graph.nodes[upstream]["end_time"] is not None
        ]
        ready_time = max(upstream_end_times) if upstream_end_times else flow_run.start_time
        waits[node] = seconds_between(ready_time, start_time)
    return waits


def read_flow_run_by_name(flow_run_name: str) -> FlowRun:
    with get_client(sync_client=True) as client:
        flow_runs = client.read_flow_runs(
            flow_run_filter=FlowRunFilter(name=FlowRunFilterName(any_=[flow_run_name])),
            sort=FlowRunSort.START_TIME_DESC,
            limit=1,
        )
    if not flow_runs:
        raise RuntimeError(f"Flow run {flow_run_name!r} was not found in Prefect API.")
    return flow_runs[0]


def read_task_runs(flow_run_id: str) -> list[TaskRun]:
    with get_client(sync_client=True) as client:
        return client.read_task_runs(
            flow_run_filter=FlowRunFilter(id=FlowRunFilterId(any_=[flow_run_id])),
            sort=TaskRunSort.EXPECTED_START_TIME_ASC,
        )


def wait_for_task_runs(flow_run_id: str, expected_minimum: int = 1) -> list[TaskRun]:
    for _ in range(30):
        task_runs = read_task_runs(flow_run_id)
        if len(task_runs) >= expected_minimum and all(task_run.end_time for task_run in task_runs):
            return task_runs
        time.sleep(0.2)
    return read_task_runs(flow_run_id)


def run_flow_once(
    flow_name: str,
    run_number: int,
    execution_mode: str,
    max_workers: int,
    parameters: dict[str, Any],
    benchmark_id: str,
) -> RunMetrics:
    flow_fn = FLOW_BY_NAME[flow_name]
    flow_run_name = f"benchmark-{benchmark_id}-{flow_name}-{run_number:03d}"
    selected_flow = flow_fn.with_options(
        flow_run_name=flow_run_name,
        task_runner=build_task_runner(execution_mode, max_workers=max_workers),
    )

    selected_flow(execution_mode=execution_mode, **parameters)
    flow_run = read_flow_run_by_name(flow_run_name)
    task_runs = wait_for_task_runs(str(flow_run.id))

    graph = build_task_graph(task_runs)
    queue_waits = calculate_queue_waits(graph, flow_run)
    critical_path = find_critical_path(graph)

    total_flow_time = seconds_between(flow_run.start_time, flow_run.end_time)
    task_duration_sum = sum(timedelta_seconds(task_run.total_run_time) for task_run in task_runs)
    executor_capacity = max_workers * total_flow_time
    idle_share = 1 - task_duration_sum / executor_capacity if executor_capacity else 0.0

    critical_wait_sum = sum(queue_waits[node] for node in critical_path)
    critical_path_length = len(critical_path)
    critical_path_wait = critical_wait_sum / critical_path_length if critical_path_length else 0.0

    return RunMetrics(
        flow_name=flow_name,
        flow_run_id=str(flow_run.id),
        total_flow_time_seconds=total_flow_time,
        average_queue_wait_seconds=statistics.fmean(queue_waits.values()) if queue_waits else 0.0,
        critical_path_queue_wait_seconds=critical_path_wait,
        executor_idle_share=max(min(idle_share, 1.0), 0.0),
        task_count=len(task_runs),
        critical_path_length=critical_path_length,
    )


def summarize(flow_name: str, metrics: list[RunMetrics]) -> SummaryMetrics:
    return SummaryMetrics(
        flow_name=flow_name,
        runs=len(metrics),
        task_count_mean=statistics.fmean(metric.task_count for metric in metrics),
        critical_path_length_mean=statistics.fmean(
            metric.critical_path_length for metric in metrics
        ),
        total_flow_time_mean=statistics.fmean(
            metric.total_flow_time_seconds for metric in metrics
        ),
        total_flow_time_stdev=statistics.stdev(
            metric.total_flow_time_seconds for metric in metrics
        )
        if len(metrics) > 1
        else 0.0,
        average_queue_wait_mean=statistics.fmean(
            metric.average_queue_wait_seconds for metric in metrics
        ),
        critical_path_queue_wait_mean=statistics.fmean(
            metric.critical_path_queue_wait_seconds for metric in metrics
        ),
        executor_idle_share_mean=statistics.fmean(
            metric.executor_idle_share for metric in metrics
        ),
    )


def build_parameters(args: argparse.Namespace, flow_name: str) -> dict[str, Any]:
    common = {
        "delay_seconds": args.delay_seconds,
        "jitter_seconds": args.jitter_seconds,
        "cpu_rounds": args.cpu_rounds,
        "payload_size": args.payload_size,
        "scheduler_parallelism": 1 if args.execution_mode == "sequential" else args.max_workers,
        "alpha": args.alpha,
        "beta": args.beta,
        "gamma": args.gamma,
        "delta": args.delta,
        "scheduler_strategy": args.scheduler_strategy,
    }
    if flow_name == "deep":
        return {**common, "depth": args.depth}
    if flow_name == "wide":
        return {**common, "width": args.width}
    if flow_name == "combined":
        return {**common, "layers": args.layers, "width": args.width}
    return {**common, "width": args.width}


def format_seconds(value: float) -> str:
    return f"{value:.4f}s"


def format_percent(value: float) -> str:
    return f"{value * 100:.2f}%"


def print_summary_table(summaries: list[SummaryMetrics]) -> None:
    headers = [
        "flow",
        "runs",
        "tasks avg",
        "crit path avg",
        "flow time avg",
        "flow time sd",
        "queue wait avg",
        "crit wait avg",
        "idle avg",
    ]
    rows = [
        [
            summary.flow_name,
            str(summary.runs),
            f"{summary.task_count_mean:.1f}",
            f"{summary.critical_path_length_mean:.1f}",
            format_seconds(summary.total_flow_time_mean),
            format_seconds(summary.total_flow_time_stdev),
            format_seconds(summary.average_queue_wait_mean),
            format_seconds(summary.critical_path_queue_wait_mean),
            format_percent(summary.executor_idle_share_mean),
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
        description="Run all Prefect DAG examples repeatedly and print averaged statistics."
    )
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument(
        "--flows",
        nargs="+",
        choices=FLOW_BY_NAME.keys(),
        default=list(FLOW_BY_NAME.keys()),
    )
    parser.add_argument(
        "--execution-mode",
        choices=["sequential", "threaded", "process", "dask"],
        default="threaded",
    )
    parser.add_argument("--max-workers", type=int, default=4)
    parser.add_argument("--depth", type=int, default=8)
    parser.add_argument("--width", type=int, default=12)
    parser.add_argument("--layers", type=int, default=4)
    parser.add_argument("--delay-seconds", type=float, default=0.25)
    parser.add_argument("--jitter-seconds", type=float, default=0.15)
    parser.add_argument("--cpu-rounds", type=int, default=20_000)
    parser.add_argument("--payload-size", type=int, default=250)
    parser.add_argument("--alpha", type=float, default=0.25)
    parser.add_argument("--beta", type=float, default=0.25)
    parser.add_argument("--gamma", type=float, default=0.25)
    parser.add_argument("--delta", type=float, default=0.25)
    parser.add_argument(
        "--scheduler-strategy",
        choices=["fifo", "downstream", "weighted"],
        default="weighted",
    )
    parser.add_argument(
        "--show-prefect-logs",
        action="store_true",
        help="Print Prefect flow/task logs during benchmark runs.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if not args.show_prefect_logs:
        logging.getLogger("prefect").setLevel(logging.WARNING)

    benchmark_id = uuid.uuid4().hex[:8]
    summaries: list[SummaryMetrics] = []

    print(
        "Benchmark parameters: "
        f"runs={args.runs}, execution_mode={args.execution_mode}, "
        f"max_workers={args.max_workers}, benchmark_id={benchmark_id}",
        flush=True,
    )

    for flow_name in args.flows:
        print(f"\nRunning {flow_name} flow {args.runs} times...", flush=True)
        parameters = build_parameters(args, flow_name)
        run_metrics: list[RunMetrics] = []

        for run_number in range(1, args.runs + 1):
            metrics = run_flow_once(
                flow_name=flow_name,
                run_number=run_number,
                execution_mode=args.execution_mode,
                max_workers=args.max_workers,
                parameters=parameters,
                benchmark_id=benchmark_id,
            )
            run_metrics.append(metrics)
            print(
                f"  {run_number:03d}/{args.runs}: "
                f"flow_time={format_seconds(metrics.total_flow_time_seconds)}, "
                f"queue_wait={format_seconds(metrics.average_queue_wait_seconds)}, "
                f"crit_wait={format_seconds(metrics.critical_path_queue_wait_seconds)}, "
                f"idle={format_percent(metrics.executor_idle_share)}",
                flush=True,
            )

        summaries.append(summarize(flow_name, run_metrics))

    print("\nAveraged statistics", flush=True)
    print_summary_table(summaries)


if __name__ == "__main__":
    main()
