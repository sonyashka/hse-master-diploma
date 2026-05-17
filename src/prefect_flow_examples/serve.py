from __future__ import annotations

from prefect import serve

from prefect_flow_examples.flows import combined_flow, deep_flow, fan_in_flow, wide_flow


DEFAULT_WORK = {
    "execution_mode": "threaded",
    "scheduler_parallelism": 4,
    "delay_seconds": 0.25,
    "jitter_seconds": 0.15,
    "cpu_rounds": 20_000,
    "payload_size": 250,
    "alpha": 0.25,
    "beta": 0.25,
    "gamma": 0.25,
    "delta": 0.25,
    "scheduler_strategy": "weighted",
}


def main() -> None:
    deployments = [
        deep_flow.to_deployment(
            name="dag-deep",
            tags=["local", "dag-shape", "deep"],
            parameters={**DEFAULT_WORK, "depth": 8},
        ),
        wide_flow.to_deployment(
            name="dag-wide",
            tags=["local", "dag-shape", "wide"],
            parameters={**DEFAULT_WORK, "width": 12},
        ),
        combined_flow.to_deployment(
            name="dag-combined",
            tags=["local", "dag-shape", "combined"],
            parameters={
                **DEFAULT_WORK,
                "layers": 4,
                "width": 5,
            },
        ),
        fan_in_flow.to_deployment(
            name="dag-fan-in",
            tags=["local", "dag-shape", "fan-in"],
            parameters={**DEFAULT_WORK, "width": 8},
        ),
    ]

    serve(*deployments)


if __name__ == "__main__":
    main()
