__all__ = ["Harness", "BenchmarkResults"]


def __getattr__(name: str):
    if name not in __all__:
        raise AttributeError(f"module {__name__} has no attribute {name}")

    from cli_bench.harness import BenchmarkResults, Harness

    return {"Harness": Harness, "BenchmarkResults": BenchmarkResults}[name]
