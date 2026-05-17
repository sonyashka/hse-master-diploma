from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping, Optional

import networkx as nx


@dataclass(frozen=True)
class WeightCoefficients:
    alpha: float
    beta: float
    gamma: float
    delta: float


EQUAL_WEIGHTS = WeightCoefficients(alpha=0.25, beta=0.25, gamma=0.25, delta=0.25)

WEIGHT_SCENARIOS: dict[str, WeightCoefficients] = {
    "equal": EQUAL_WEIGHTS,
    "downstream_focus": WeightCoefficients(alpha=0.45, beta=0.20, gamma=0.20, delta=0.15),
    "depth_focus": WeightCoefficients(alpha=0.20, beta=0.45, gamma=0.25, delta=0.10),
    "critical_path_focus": WeightCoefficients(alpha=0.20, beta=0.25, gamma=0.45, delta=0.10),
    "betweenness_focus": WeightCoefficients(alpha=0.20, beta=0.20, gamma=0.15, delta=0.45),
}

SCENARIO_LABELS = {
    "equal": "Equal Weights",
    "downstream_focus": "Downstream Focus",
    "depth_focus": "Depth Focus",
    "critical_path_focus": "Critical Path Focus",
    "betweenness_focus": "Betweenness Focus",
}

SchedulerStrategy = str

SCHEDULER_STRATEGIES = {
    "fifo": "FIFO",
    "downstream": "Downstream",
    "weighted": "Weighted Scheduler",
}


@dataclass(frozen=True)
class NodeMetrics:
    downstream_count: int
    height: int
    is_critical: int
    betweenness: float
    downstream_norm: float
    height_norm: float
    betweenness_norm: float
    weight: float


@dataclass(frozen=True)
class GraphAnalysis:
    graph: nx.DiGraph
    critical_path: list[str]
    metrics_by_node: dict[str, NodeMetrics]


@dataclass(frozen=True)
class QueueEvent:
    event: str
    node: str
    timestamp: datetime
    active_count: int
    ready_nodes: tuple[str, ...]


def validate_dag(graph: nx.DiGraph, task_mapping: Mapping[str, Any]) -> None:
    if not graph.is_directed():
        raise ValueError("DAG validation failed: graph must be directed.")

    unknown_edge_nodes = [
        (source, target)
        for source, target in graph.edges
        if source not in graph.nodes or target not in graph.nodes
    ]
    if unknown_edge_nodes:
        raise ValueError(f"DAG validation failed: unknown edge nodes: {unknown_edge_nodes}")

    missing_tasks = [node for node in graph.nodes if node not in task_mapping]
    if missing_tasks:
        raise ValueError(f"DAG validation failed: missing Prefect task mapping: {missing_tasks}")

    if not nx.is_directed_acyclic_graph(graph):
        cycle = nx.find_cycle(graph, orientation="original")
        raise ValueError(f"DAG validation failed: graph contains a cycle: {cycle}")


def normalize(values_by_node: Mapping[str, float]) -> dict[str, float]:
    values = list(values_by_node.values())
    minimum = min(values)
    maximum = max(values)
    if maximum == minimum:
        return {node: 0.0 for node in values_by_node}
    return {
        node: (value - minimum) / (maximum - minimum)
        for node, value in values_by_node.items()
    }


def calculate_heights(graph: nx.DiGraph) -> dict[str, int]:
    heights: dict[str, int] = {}
    for node in reversed(list(nx.topological_sort(graph))):
        successors = list(graph.successors(node))
        heights[node] = 0 if not successors else 1 + max(heights[successor] for successor in successors)
    return heights


def analyze_graph(
    graph: nx.DiGraph,
    task_mapping: Mapping[str, Any],
    coefficients: WeightCoefficients = EQUAL_WEIGHTS,
) -> GraphAnalysis:
    validate_dag(graph, task_mapping)

    downstream_counts = {
        node: len(nx.descendants(graph, node))
        for node in graph.nodes
    }
    heights = calculate_heights(graph)
    critical_path = [str(node) for node in nx.dag_longest_path(graph)]
    critical_nodes = set(critical_path)
    betweenness = nx.betweenness_centrality(graph, normalized=True)

    downstream_norm = normalize(downstream_counts)
    height_norm = normalize(heights)
    betweenness_norm = normalize(betweenness)

    metrics_by_node: dict[str, NodeMetrics] = {}
    for node in graph.nodes:
        is_critical = 1 if node in critical_nodes else 0
        weight = (
            coefficients.alpha * downstream_norm[node]
            + coefficients.beta * height_norm[node]
            + coefficients.gamma * is_critical
            + coefficients.delta * betweenness_norm[node]
        )
        metrics_by_node[node] = NodeMetrics(
            downstream_count=downstream_counts[node],
            height=heights[node],
            is_critical=is_critical,
            betweenness=betweenness[node],
            downstream_norm=downstream_norm[node],
            height_norm=height_norm[node],
            betweenness_norm=betweenness_norm[node],
            weight=weight,
        )

    return GraphAnalysis(
        graph=graph,
        critical_path=critical_path,
        metrics_by_node=metrics_by_node,
    )


class ReadyQueue:
    def __init__(self, analysis: GraphAnalysis, strategy: SchedulerStrategy = "weighted") -> None:
        if strategy not in SCHEDULER_STRATEGIES:
            raise ValueError(
                f"Unknown scheduler strategy {strategy!r}. "
                f"Expected one of: {', '.join(SCHEDULER_STRATEGIES)}"
            )
        self.analysis = analysis
        self.strategy = strategy
        self.completed: set[str] = set()
        self.submitted: set[str] = set()
        self.enqueue_order: dict[str, int] = {}
        self._next_order = 0
        self.events: list[QueueEvent] = []

    def is_complete(self) -> bool:
        return len(self.completed) == self.analysis.graph.number_of_nodes()

    def mark_submitted(self, node: str, active_count: int = 0) -> None:
        self.submitted.add(node)
        self.log_event("submitted", node, active_count)

    def mark_completed(self, node: str, active_count: int = 0) -> None:
        self.completed.add(node)
        self.log_event("completed", node, active_count)

    def ready_nodes(self) -> list[str]:
        ready = []
        for node in self.analysis.graph.nodes:
            if node in self.completed or node in self.submitted:
                continue
            if all(upstream in self.completed for upstream in self.analysis.graph.predecessors(node)):
                if node not in self.enqueue_order:
                    self.enqueue_order[node] = self._next_order
                    self._next_order += 1
                    self.log_event("ready", node, 0)
                ready.append(node)
        return sorted(ready, key=self._priority_key)

    def pop_next(self, active_count: int = 0) -> Optional[str]:
        ready = self.ready_nodes()
        if not ready:
            return None
        node = ready[0]
        self.mark_submitted(node, active_count)
        return node

    def _priority_key(self, node: str) -> tuple[float, int, int, int]:
        metrics = self.analysis.metrics_by_node[node]
        if self.strategy == "fifo":
            return (0.0, 0, 0, self.enqueue_order[node])
        if self.strategy == "downstream":
            return (
                -float(metrics.downstream_count),
                -metrics.downstream_count,
                -metrics.height,
                self.enqueue_order[node],
            )
        return (
            -metrics.weight,
            -metrics.downstream_count,
            -metrics.height,
            self.enqueue_order[node],
        )

    def log_event(self, event: str, node: str, active_count: int) -> None:
        self.events.append(
            QueueEvent(
                event=event,
                node=node,
                timestamp=datetime.now(timezone.utc),
                active_count=active_count,
                ready_nodes=tuple(self.ready_nodes_snapshot()),
            )
        )

    def ready_nodes_snapshot(self) -> list[str]:
        ready = []
        for node in self.analysis.graph.nodes:
            if node in self.completed or node in self.submitted:
                continue
            if all(upstream in self.completed for upstream in self.analysis.graph.predecessors(node)):
                ready.append(node)
        return ready


def wait_for_first_completed(active_futures: Mapping[str, Any], poll_seconds: float = 0.01) -> str:
    while True:
        for node, future in active_futures.items():
            if future.state.is_final():
                future.result()
                return node
        time.sleep(poll_seconds)
