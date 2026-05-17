from __future__ import annotations

import time
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Union

from prefect import flow, get_run_logger, task
from prefect.task_runners import ProcessPoolTaskRunner, ThreadPoolTaskRunner

from prefect_flow_examples.dag_spec import build_graph, instantiate_spec
from prefect_flow_examples.graph_scheduler import (
    ReadyQueue,
    WeightCoefficients,
    analyze_graph,
    wait_for_first_completed,
)

ExecutionMode = str


@dataclass(frozen=True)
class WorkProfile:
    delay_seconds: float
    jitter_seconds: float
    cpu_rounds: int
    payload_size: int


def build_work_profile(
    delay_seconds: float,
    jitter_seconds: float,
    cpu_rounds: int,
    payload_size: int,
) -> WorkProfile:
    return WorkProfile(
        delay_seconds=max(delay_seconds, 0),
        jitter_seconds=max(jitter_seconds, 0),
        cpu_rounds=max(cpu_rounds, 0),
        payload_size=max(payload_size, 1),
    )


def simulate_work(name: str, seed: int, profile: WorkProfile) -> int:
    jitter = ((seed + len(name)) % 7) * profile.jitter_seconds / 6 if profile.jitter_seconds else 0
    time.sleep(profile.delay_seconds + jitter)

    checksum = seed
    for index in range(profile.cpu_rounds):
        checksum = (checksum * 33 + index + len(name)) % 1_000_003

    payload = [((checksum + index) % 97) for index in range(profile.payload_size)]
    return checksum + sum(payload)


def build_task_runner(execution_mode: ExecutionMode, max_workers: int):
    if execution_mode == "threaded":
        return ThreadPoolTaskRunner(max_workers=max_workers)
    if execution_mode == "process":
        return ProcessPoolTaskRunner(max_workers=max_workers)
    if execution_mode == "dask":
        try:
            from prefect_dask import DaskTaskRunner
        except ImportError as exc:
            raise RuntimeError(
                "Dask mode requires extra dependencies. Install with: "
                'python -m pip install -e ".[dask]"'
            ) from exc

        return DaskTaskRunner(
            cluster_kwargs={
                "n_workers": max_workers,
                "threads_per_worker": 1,
            }
        )

    return ThreadPoolTaskRunner(max_workers=1)


def run_user_flow(
    flow_fn,
    execution_mode: ExecutionMode,
    max_workers: int,
    **parameters,
):
    scheduler_parallelism = 1 if execution_mode == "sequential" else max_workers
    parameters.setdefault("scheduler_parallelism", scheduler_parallelism)
    selected = flow_fn.with_options(
        task_runner=build_task_runner(execution_mode, max_workers=max_workers)
    )
    return selected(execution_mode=execution_mode, **parameters)


def run_step(name: str, value: int, profile: WorkProfile) -> int:
    logger = get_run_logger()
    logger.info("start %s with value=%s", name, value)
    work_score = simulate_work(name, value, profile)
    result = value + 1 + work_score % 17
    logger.info("finish %s with result=%s", name, result)
    return result


def run_multiply_step(name: str, value: int, multiplier: int, profile: WorkProfile) -> int:
    logger = get_run_logger()
    logger.info("start %s with value=%s multiplier=%s", name, value, multiplier)
    work_score = simulate_work(name, value + multiplier, profile)
    result = value * multiplier + work_score % 23
    logger.info("finish %s with result=%s", name, result)
    return result


def run_reduce_sum(name: str, values: Iterable[int], profile: WorkProfile) -> int:
    materialized = list(values)
    logger = get_run_logger()
    logger.info("start %s with %s input values", name, len(materialized))
    work_score = simulate_work(name, sum(materialized), profile)
    result = sum(materialized) + work_score % 31
    logger.info("finish %s with result=%s", name, result)
    return result


def run_write_report(name: str, total: int, profile: WorkProfile) -> dict[str, Union[int, str]]:
    logger = get_run_logger()
    logger.info("write %s with total=%s", name, total)
    work_score = simulate_work(name, total, profile)
    return {"report": name, "total": total, "checksum": work_score}


@task(log_prints=True)
def execute_node(
    node_id: str,
    operation: str,
    params: dict[str, Any],
    upstream_values: list[Any],
    profile: WorkProfile,
) -> Any:
    if operation == "step":
        value = upstream_values[0] if upstream_values else int(params.get("value", 0))
        return run_step(node_id, value, profile)
    if operation == "multiply_step":
        value = upstream_values[0] if upstream_values else int(params.get("value", 1))
        multiplier = int(params.get("multiplier", 2))
        return run_multiply_step(node_id, value, multiplier, profile)
    if operation == "reduce_sum":
        return run_reduce_sum(node_id, upstream_values, profile)
    if operation == "write_report":
        total = sum(upstream_values)
        return run_write_report(node_id, total, profile)

    raise ValueError(f"Unknown node operation: {operation}")


def execute_dag_spec(
    spec_name: str,
    spec_parameters: dict[str, Any],
    profile: WorkProfile,
    scheduler_parallelism: int,
    coefficients: WeightCoefficients,
    scheduler_strategy: str,
) -> Any:
    spec = instantiate_spec(spec_name, spec_parameters)
    graph = build_graph(spec)
    task_mapping = {node_id: spec.nodes[node_id].operation for node_id in graph.nodes}
    analysis = analyze_graph(graph, task_mapping, coefficients)
    ready_queue = ReadyQueue(analysis, strategy=scheduler_strategy)
    results: dict[str, Any] = {}
    active: dict[str, Any] = {}
    max_active = max(scheduler_parallelism, 1)

    while not ready_queue.is_complete():
        while len(active) < max_active:
            node_id = ready_queue.pop_next(active_count=len(active))
            if node_id is None:
                break
            node = spec.nodes[node_id]
            upstream_values = [results[upstream] for upstream in graph.predecessors(node_id)]
            node_task = execute_node.with_options(task_run_name=node_id)
            results[node_id] = active[node_id] = node_task.submit(
                node_id,
                node.operation,
                node.params,
                upstream_values,
                profile,
            )

        if not active:
            raise RuntimeError("Ready queue is empty before DAG completion.")

        completed_node = wait_for_first_completed(active)
        active.pop(completed_node)
        ready_queue.mark_completed(completed_node, active_count=len(active))

    terminal_nodes = [node for node in graph.nodes if graph.out_degree(node) == 0]
    if len(terminal_nodes) != 1:
        raise ValueError(f"DAG spec {spec_name!r} must have exactly one terminal node.")
    return results[terminal_nodes[0]].result()


@flow(name="deep-flow", log_prints=True)
def deep_flow(
    execution_mode: str = "threaded",
    depth: int = 8,
    delay_seconds: float = 0.25,
    jitter_seconds: float = 0.15,
    cpu_rounds: int = 20_000,
    payload_size: int = 250,
    scheduler_parallelism: int = 4,
    alpha: float = 0.25,
    beta: float = 0.25,
    gamma: float = 0.25,
    delta: float = 0.25,
    scheduler_strategy: str = "weighted",
) -> int:
    """Deep graph: one long dependency chain."""
    profile = build_work_profile(delay_seconds, jitter_seconds, cpu_rounds, payload_size)
    coefficients = WeightCoefficients(alpha=alpha, beta=beta, gamma=gamma, delta=delta)
    return execute_dag_spec(
        "deep",
        {"depth": depth},
        profile,
        scheduler_parallelism,
        coefficients,
        scheduler_strategy,
    )


@flow(name="wide-flow", log_prints=True)
def wide_flow(
    execution_mode: str = "threaded",
    width: int = 12,
    delay_seconds: float = 0.25,
    jitter_seconds: float = 0.15,
    cpu_rounds: int = 20_000,
    payload_size: int = 250,
    scheduler_parallelism: int = 4,
    alpha: float = 0.25,
    beta: float = 0.25,
    gamma: float = 0.25,
    delta: float = 0.25,
    scheduler_strategy: str = "weighted",
) -> int:
    """Wide graph: many independent branches joined by one reducer."""
    profile = build_work_profile(delay_seconds, jitter_seconds, cpu_rounds, payload_size)
    coefficients = WeightCoefficients(alpha=alpha, beta=beta, gamma=gamma, delta=delta)
    return execute_dag_spec(
        "wide",
        {"width": width},
        profile,
        scheduler_parallelism,
        coefficients,
        scheduler_strategy,
    )


@flow(name="combined-flow", log_prints=True)
def combined_flow(
    execution_mode: str = "threaded",
    layers: int = 4,
    width: int = 5,
    delay_seconds: float = 0.25,
    jitter_seconds: float = 0.15,
    cpu_rounds: int = 20_000,
    payload_size: int = 250,
    scheduler_parallelism: int = 4,
    alpha: float = 0.25,
    beta: float = 0.25,
    gamma: float = 0.25,
    delta: float = 0.25,
    scheduler_strategy: str = "weighted",
) -> int:
    """Combined graph: deep chain of wide layers."""
    profile = build_work_profile(delay_seconds, jitter_seconds, cpu_rounds, payload_size)
    coefficients = WeightCoefficients(alpha=alpha, beta=beta, gamma=gamma, delta=delta)
    return execute_dag_spec(
        "combined",
        {"layers": layers, "width": width},
        profile,
        scheduler_parallelism,
        coefficients,
        scheduler_strategy,
    )


@flow(name="fan-in-flow", log_prints=True)
def fan_in_flow(
    execution_mode: str = "threaded",
    width: int = 8,
    delay_seconds: float = 0.25,
    jitter_seconds: float = 0.15,
    cpu_rounds: int = 20_000,
    payload_size: int = 250,
    scheduler_parallelism: int = 4,
    alpha: float = 0.25,
    beta: float = 0.25,
    gamma: float = 0.25,
    delta: float = 0.25,
    scheduler_strategy: str = "weighted",
) -> dict[str, Union[int, str]]:
    """Fan-in graph: extract/transform branches converge into aggregate/write tasks."""
    profile = build_work_profile(delay_seconds, jitter_seconds, cpu_rounds, payload_size)
    coefficients = WeightCoefficients(alpha=alpha, beta=beta, gamma=gamma, delta=delta)
    return execute_dag_spec(
        "fan_in",
        {"width": width},
        profile,
        scheduler_parallelism,
        coefficients,
        scheduler_strategy,
    )
