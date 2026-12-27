"""Reusable Apache Airflow components for DagFoundry.

Keep package initialization free of Airflow imports so offline tools and unit tests can import
runtime configuration and protocol helpers without Airflow installed.
"""

from dagfoundry_plugins.protocol import ContainerProtocolError, ContainerRuntime

__all__ = ["ContainerProtocolError", "ContainerRuntime"]
