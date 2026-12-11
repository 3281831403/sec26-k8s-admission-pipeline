"""Admission review over workload manifests.

Records are manifests submitted to one namespace.  Replicas and CPU
requests are banded, so a reviewer can ask how many manifests of one
size and kind a namespace already holds."""

from . import cache, index, ingest, pipeline, query, report
from .pipeline import Pipeline, run

__all__ = ["Pipeline", "run", "cache", "index", "ingest", "pipeline", "query", "report"]
