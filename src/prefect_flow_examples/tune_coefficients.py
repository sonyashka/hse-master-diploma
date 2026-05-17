from __future__ import annotations

import argparse
import logging
import statistics
import uuid
from dataclasses import dataclass
from typing import Any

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
from prefect_flow_examples.graph_scheduler import (
    SCENARIO_LABELS,
    WEIGHT_SCENARIOS,
    WeightCoefficients,
)


GRAPH_LABELS = {
    "deep": "Deep DAG",
    "wide": "Wide DAG",
    "combined": "Combined DAG",
    "fan_in": "Fan-in DAG",
}


@dataclass(frozen=True)
class CoefficientRunMetrics:
    total_task_time_seconds: float
    average_queue_wait_seconds: float
    critical_path_queue_wait_seconds: float
    executor_idle_share: float


@dataclass(frozen=True)
class CoefficientScenarioSummary:
    scenario_key: str
    label: str
    coefficients: WeightCoefficients
    runs: int
    total_task_time_avg: float
    average_queue_wait_avg: float
    critical_path_queue_wait_avg: float
    executor_idle_share_avg: float


def build_parameters(
    args: argparse.Namespace,
    flow_name: str,
    coefficients: WeightCoefficients,
) -> dict[str, Any]:
    common = {
        "delay_seconds": args.delay_seconds,
        "jitter_seconds": args.jitter_seconds,
        "cpu_rounds": args.cpu_rounds,
        "payload_size": args.payload_size,
        "scheduler_parallelism": args.parallelism,
        "alpha": coefficients.alpha,
        "beta": coefficients.beta,
        "gamma": coefficients.gamma,
        "delta": coefficients.delta,
        "scheduler_strategy": "weighted",
    }
    if flow_name == "deep":
        return {**common, "depth": args.depth}
    if flow_name == "wide":
        return {**common, "width": args.width}
    if flow_name == "combined":
        return {**common, "layers": args.layers, "width": args.width}
    return {**common, "width": args.width}


def calculate_run_metrics(flow_run_name: str, workers: int) -> CoefficientRunMetrics:
    flow_run = read_flow_run_by_name(flow_run_name)
    task_runs = wait_for_task_runs(str(flow_run.id))
    graph = build_task_graph(task_runs)
    queue_waits = calculate_queue_waits(graph, flow_run)
    critical_path = find_critical_path(graph)

    start_times = [task_run.start_time for task_run in task_runs if task_run.start_time]
    end_times = [task_run.end_time for task_run in task_runs if task_run.end_time]
    if not start_times or not end_times:
        total_task_time = 0.0
    else:
        total_task_time = seconds_between(min(start_times), max(end_times))

    task_duration_sum = sum(timedelta_seconds(task_run.total_run_time) for task_run in task_runs)
    executor_capacity = workers * total_task_time
    idle_share = 1 - task_duration_sum / executor_capacity if executor_capacity else 0.0

    critical_wait_sum = sum(queue_waits[node] for node in critical_path)
    critical_wait = critical_wait_sum / len(critical_path) if critical_path else 0.0

    return CoefficientRunMetrics(
        total_task_time_seconds=total_task_time,
        average_queue_wait_seconds=statistics.fmean(queue_waits.values()) if queue_waits else 0.0,
        critical_path_queue_wait_seconds=critical_wait,
        executor_idle_share=max(min(idle_share, 1.0), 0.0),
    )


def run_once(
    flow_name: str,
    scenario_key: str,
    run_number: int,
    args: argparse.Namespace,
    benchmark_id: str,
    coefficients: WeightCoefficients,
) -> CoefficientRunMetrics:
    flow_fn = FLOW_BY_NAME[flow_name]
    flow_run_name = (
        f"coeff-{benchmark_id}-{flow_name}-{scenario_key}-{run_number:03d}"
    )
    selected_flow = flow_fn.with_options(
        flow_run_name=flow_run_name,
        task_runner=build_task_runner(args.execution_mode, max_workers=args.workers),
    )
    selected_flow(
        execution_mode=args.execution_mode,
        **build_parameters(args, flow_name, coefficients),
    )
    return calculate_run_metrics(flow_run_name, workers=args.workers)


def summarize_scenario(
    scenario_key: str,
    coefficients: WeightCoefficients,
    run_metrics: list[CoefficientRunMetrics],
) -> CoefficientScenarioSummary:
    return CoefficientScenarioSummary(
        scenario_key=scenario_key,
        label=SCENARIO_LABELS[scenario_key],
        coefficients=coefficients,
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


def print_graph_table(flow_name: str, summaries: list[CoefficientScenarioSummary]) -> None:
    print("\n" + "=" * 96)
    print(f"Тип графа: {GRAPH_LABELS[flow_name]}")
    print("=" * 96)

    headers = [
        "Scenario",
        "alpha",
        "beta",
        "gamma",
        "delta",
        "T_total avg",
        "T_wait avg",
        "T_crit_wait avg",
        "Idle avg",
    ]
    rows = [
        [
            summary.label,
            f"{summary.coefficients.alpha:.2f}",
            f"{summary.coefficients.beta:.2f}",
            f"{summary.coefficients.gamma:.2f}",
            f"{summary.coefficients.delta:.2f}",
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
        description="Run coefficient scenarios for all DAG types and compare scheduling metrics."
    )
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument(
        "--flows",
        nargs="+",
        choices=FLOW_BY_NAME.keys(),
        default=list(FLOW_BY_NAME.keys()),
    )
    parser.add_argument(
        "--scenarios",
        nargs="+",
        choices=WEIGHT_SCENARIOS.keys(),
        default=list(WEIGHT_SCENARIOS.keys()),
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
        help="Print Prefect flow/task logs during tuning runs.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if not args.show_prefect_logs:
        logging.getLogger("prefect").setLevel(logging.WARNING)

    benchmark_id = uuid.uuid4().hex[:8]
    print(
        "Coefficient tuning parameters: "
        f"runs={args.runs}, workers={args.workers}, parallelism={args.parallelism}, "
        f"execution_mode={args.execution_mode}, benchmark_id={benchmark_id}",
        flush=True,
    )

    for flow_name in args.flows:
        summaries: list[CoefficientScenarioSummary] = []
        for scenario_key in args.scenarios:
            coefficients = WEIGHT_SCENARIOS[scenario_key]
            print(
                f"\nRunning {GRAPH_LABELS[flow_name]} / {SCENARIO_LABELS[scenario_key]} "
                f"({args.runs} runs)...",
                flush=True,
            )
            run_metrics: list[CoefficientRunMetrics] = []
            for run_number in range(1, args.runs + 1):
                metrics = run_once(
                    flow_name=flow_name,
                    scenario_key=scenario_key,
                    run_number=run_number,
                    args=args,
                    benchmark_id=benchmark_id,
                    coefficients=coefficients,
                )
                run_metrics.append(metrics)
                print(
                    f"  {run_number:03d}/{args.runs}: "
                    f"T_total={format_seconds(metrics.total_task_time_seconds)}, "
                    f"T_wait={format_seconds(metrics.average_queue_wait_seconds)}, "
                    f"T_crit_wait={format_seconds(metrics.critical_path_queue_wait_seconds)}, "
                    f"idle={format_percent(metrics.executor_idle_share)}",
                    flush=True,
                )
            summaries.append(summarize_scenario(scenario_key, coefficients, run_metrics))

        print_graph_table(flow_name, summaries)


if __name__ == "__main__":
    main()
