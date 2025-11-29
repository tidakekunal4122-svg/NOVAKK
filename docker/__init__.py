"""Minimal docker SDK stub for test environments without docker installed."""

from docker.errors import DockerException  # type: ignore


def from_env():
    raise ModuleNotFoundError("Docker SDK is not available in this environment.")
