class Container:
    """Minimal stand-in for docker SDK's Container."""

    def __init__(self, *_, **__):
        self.attrs = {}

    def exec_run(self, *args, **kwargs):  # pragma: no cover - stub behaviour
        raise NotImplementedError("Docker SDK is not available in this environment.")

    def put_archive(self, *args, **kwargs):  # pragma: no cover - stub behaviour
        raise NotImplementedError("Docker SDK is not available in this environment.")
