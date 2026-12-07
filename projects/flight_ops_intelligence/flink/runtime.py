"""Shared Flink runtime configuration for local and remote execution."""

from __future__ import annotations

import os


def configure_execution(configuration, checkpoint_storage: str, state_backend: str | None = None):
    """Apply common settings without coupling jobs to one deployment target."""
    configuration.set_string("execution.checkpointing.storage", "filesystem")
    configuration.set_string("execution.checkpointing.dir", checkpoint_storage)
    if state_backend:
        configuration.set_string("state.backend.type", state_backend)

    remote_host = os.getenv("FLINK_REMOTE_HOST", "").strip()
    if remote_host:
        configuration.set_string("deployment.target", "remote")
        configuration.set_string("rest.address", remote_host)
        configuration.set_integer("rest.port", int(os.getenv("FLINK_REMOTE_PORT", "8081")))
    return configuration


def create_stream_environment(configuration):
    """Use the CLI-provided remote context when submitted, otherwise local."""
    from pyflink.datastream import StreamExecutionEnvironment

    return StreamExecutionEnvironment.get_execution_environment(configuration)
