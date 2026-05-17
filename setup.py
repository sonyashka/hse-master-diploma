from setuptools import find_packages, setup


setup(
    name="prefect-flow-dag-examples",
    version="0.1.0",
    description="Local Prefect flows for testing DAG shapes and execution modes.",
    package_dir={"": "src"},
    packages=find_packages(where="src"),
    package_data={"prefect_flow_examples": ["dag_specs/*.yaml"]},
    python_requires=">=3.9",
    install_requires=[
        "networkx>=2.8,<4",
        "prefect>=3,<4",
        "PyYAML>=6,<7",
    ],
    extras_require={
        "dask": [
            "prefect-dask>=0.3",
        ],
    },
)
