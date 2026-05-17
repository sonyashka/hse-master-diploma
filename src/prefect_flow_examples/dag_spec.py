from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import networkx as nx
import yaml


SPEC_DIR = Path(__file__).parent / "dag_specs"


@dataclass(frozen=True)
class DagNode:
    id: str
    operation: str
    params: dict[str, Any]


@dataclass(frozen=True)
class DagSpec:
    name: str
    nodes: dict[str, DagNode]
    edges: list[tuple[str, str]]


def load_raw_spec(name: str) -> dict[str, Any]:
    spec_path = SPEC_DIR / f"{name}.yaml"
    if not spec_path.exists():
        raise FileNotFoundError(f"DAG spec was not found: {spec_path}")

    with spec_path.open("r", encoding="utf-8") as spec_file:
        loaded = yaml.safe_load(spec_file)

    if not isinstance(loaded, dict):
        raise ValueError(f"DAG spec {spec_path} must contain a mapping.")
    return loaded


def build_graph(spec: DagSpec) -> nx.DiGraph:
    graph = nx.DiGraph(name=spec.name)
    for node_id, node in spec.nodes.items():
        graph.add_node(node_id, operation=node.operation, params=node.params)
    graph.add_edges_from(spec.edges)

    if not nx.is_directed_acyclic_graph(graph):
        raise ValueError(f"DAG spec {spec.name!r} contains a cycle.")

    missing_edges = [
        (source, target)
        for source, target in spec.edges
        if source not in spec.nodes or target not in spec.nodes
    ]
    if missing_edges:
        raise ValueError(f"DAG spec {spec.name!r} has edges with unknown nodes: {missing_edges}")

    return graph


def instantiate_spec(name: str, parameters: dict[str, Any]) -> DagSpec:
    raw_spec = load_raw_spec(name)
    template = raw_spec["template"]
    kind = template["kind"]

    if kind == "deep_chain":
        spec = instantiate_deep(raw_spec, parameters)
    elif kind == "wide_fan_in":
        spec = instantiate_wide(raw_spec, parameters)
    elif kind == "layered_fan_in":
        spec = instantiate_combined(raw_spec, parameters)
    elif kind == "extract_transform_fan_in":
        spec = instantiate_fan_in(raw_spec, parameters)
    else:
        raise ValueError(f"Unknown DAG template kind: {kind}")

    build_graph(spec)
    return spec


def node(node_id: str, operation: str, **params: Any) -> DagNode:
    return DagNode(id=node_id, operation=operation, params=params)


def instantiate_deep(raw_spec: dict[str, Any], parameters: dict[str, Any]) -> DagSpec:
    template = raw_spec["template"]
    depth = int(parameters[template["repeated"]["count_parameter"]])
    nodes: dict[str, DagNode] = {}
    edges: list[tuple[str, str]] = []

    seed = template["seed"]
    previous_id = seed["id"]
    nodes[previous_id] = node(previous_id, seed["operation"], value=seed.get("value", 0))

    for index in range(1, depth + 1):
        node_id = f"{template['repeated']['id_prefix']}-{index}"
        nodes[node_id] = node(node_id, template["repeated"]["operation"])
        edges.append((previous_id, node_id))
        previous_id = node_id

    terminal = template["terminal"]
    terminal_id = terminal["id"]
    nodes[terminal_id] = node(terminal_id, terminal["operation"])
    edges.append((previous_id, terminal_id))
    return DagSpec(name=raw_spec["name"], nodes=nodes, edges=edges)


def instantiate_wide(raw_spec: dict[str, Any], parameters: dict[str, Any]) -> DagSpec:
    template = raw_spec["template"]
    width = int(parameters[template["branches"]["count_parameter"]])
    terminal = template["terminal"]
    terminal_id = terminal["id"]
    nodes = {terminal_id: node(terminal_id, terminal["operation"])}
    edges: list[tuple[str, str]] = []

    for index in range(1, width + 1):
        node_id = f"{template['branches']['id_prefix']}-{index}"
        nodes[node_id] = node(node_id, template["branches"]["operation"], value=index - 1)
        edges.append((node_id, terminal_id))

    return DagSpec(name=raw_spec["name"], nodes=nodes, edges=edges)


def instantiate_combined(raw_spec: dict[str, Any], parameters: dict[str, Any]) -> DagSpec:
    template = raw_spec["template"]
    layers = int(parameters[template["layers_parameter"]])
    width = int(parameters[template["width_parameter"]])
    nodes: dict[str, DagNode] = {}
    edges: list[tuple[str, str]] = []

    seed = template["seed"]
    previous_join_id = seed["id"]
    nodes[previous_join_id] = node(previous_join_id, seed["operation"], value=seed.get("value", 0))

    for layer in range(1, layers + 1):
        branch_ids = []
        for branch in range(1, width + 1):
            branch_id = f"{template['branch']['id_prefix']}-{layer}-branch-{branch}"
            nodes[branch_id] = node(
                branch_id,
                template["branch"]["operation"],
                multiplier=layer + branch + 1,
            )
            edges.append((previous_join_id, branch_id))
            branch_ids.append(branch_id)

        join_id = f"{template['join']['id_prefix']}-{layer}-join"
        nodes[join_id] = node(join_id, template["join"]["operation"])
        edges.extend((branch_id, join_id) for branch_id in branch_ids)
        previous_join_id = join_id

    terminal = template["terminal"]
    terminal_id = terminal["id"]
    nodes[terminal_id] = node(terminal_id, terminal["operation"])
    edges.append((previous_join_id, terminal_id))
    return DagSpec(name=raw_spec["name"], nodes=nodes, edges=edges)


def instantiate_fan_in(raw_spec: dict[str, Any], parameters: dict[str, Any]) -> DagSpec:
    template = raw_spec["template"]
    width = int(parameters[template["width_parameter"]])
    aggregate_id = template["aggregate"]["id"]
    terminal_id = template["terminal"]["id"]
    nodes = {
        aggregate_id: node(aggregate_id, template["aggregate"]["operation"]),
        terminal_id: node(terminal_id, template["terminal"]["operation"]),
    }
    edges: list[tuple[str, str]] = [(aggregate_id, terminal_id)]

    for index in range(1, width + 1):
        extract_id = f"{template['extract']['id_prefix']}-{index}"
        transform_id = f"{template['transform']['id_prefix']}-{index}"
        nodes[extract_id] = node(extract_id, template["extract"]["operation"], value=index - 1)
        nodes[transform_id] = node(
            transform_id,
            template["transform"]["operation"],
            multiplier=index + 1,
        )
        edges.append((extract_id, transform_id))
        edges.append((transform_id, aggregate_id))

    return DagSpec(name=raw_spec["name"], nodes=nodes, edges=edges)
