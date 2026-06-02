"""
Content Generation Pipeline Framework.

A declarative, configuration-driven framework for building LLM-based content generation pipelines.
"""

__version__ = "1.0.0"

from .pipeline_config import PipelineConfig, load_config
from .pipeline_runner import PipelineRunner, ExecutionResult, RowResult
from .checkpoint_manager import CheckpointManager, CheckpointData
from .hook_registry import HookRegistry

__all__ = [
    "PipelineConfig",
    "load_config",
    "PipelineRunner",
    "ExecutionResult",
    "RowResult",
    "CheckpointManager",
    "CheckpointData",
    "HookRegistry",
]
