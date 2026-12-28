"""External execution engine adapters (PySpark Structured Streaming)."""

from lakectl.adapters.spark_streaming import (
    SparkStreamingConfig,
    StreamingPipelinePlan,
    build_streaming_pipeline,
)

__all__ = [
    "SparkStreamingConfig",
    "StreamingPipelinePlan",
    "build_streaming_pipeline",
]
