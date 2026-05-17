from __future__ import annotations

import argparse

from prefect_flow_examples.flows import (
    ExecutionMode,
    combined_flow,
    deep_flow,
    fan_in_flow,
    run_user_flow,
    wide_flow,
)


FLOW_BY_NAME = {
    "deep": deep_flow,
    "wide": wide_flow,
    "combined": combined_flow,
    "fan_in": fan_in_flow,
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run one local Prefect DAG example.")
    parser.add_argument("flow", choices=FLOW_BY_NAME.keys())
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
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    execution_mode: ExecutionMode = args.execution_mode
    flow_fn = FLOW_BY_NAME[args.flow]

    common = {
        "delay_seconds": args.delay_seconds,
        "jitter_seconds": args.jitter_seconds,
        "cpu_rounds": args.cpu_rounds,
        "payload_size": args.payload_size,
        "alpha": args.alpha,
        "beta": args.beta,
        "gamma": args.gamma,
        "delta": args.delta,
        "scheduler_strategy": args.scheduler_strategy,
    }
    if args.flow == "deep":
        parameters = {**common, "depth": args.depth}
    elif args.flow == "wide":
        parameters = {**common, "width": args.width}
    elif args.flow == "combined":
        parameters = {**common, "layers": args.layers, "width": args.width}
    else:
        parameters = {**common, "width": args.width}

    result = run_user_flow(
        flow_fn,
        execution_mode=execution_mode,
        max_workers=args.max_workers,
        **parameters,
    )
    print(f"Result: {result}")


if __name__ == "__main__":
    main()
