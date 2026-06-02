"""
Configuration loader and validator for the Content Generation Pipeline Framework.
Loads and validates JSON pipeline configurations at load time (fail-fast).
"""

import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from dataclasses import dataclass, field


@dataclass
class ModelConfig:
    """Model invocation configuration."""
    provider: str  # bedrock, azure, gemini
    model_id: str
    temperature: float = 0.7
    max_tokens: int = 4096

    def validate(self):
        """Validate model configuration."""
        valid_providers = {"bedrock", "azure", "gemini"}
        if self.provider not in valid_providers:
            raise ValueError(f"Invalid provider: {self.provider}. Must be one of {valid_providers}")
        if not self.model_id:
            raise ValueError("model_id cannot be empty")
        if not 0 <= self.temperature <= 2.0:
            raise ValueError(f"temperature must be between 0 and 2.0, got {self.temperature}")
        if self.max_tokens < 1:
            raise ValueError(f"max_tokens must be >= 1, got {self.max_tokens}")


@dataclass
class ValidationConfig:
    """Output validation configuration."""
    schema_path: Optional[str] = None
    repair_enabled: bool = True
    max_retries: int = 3

    def validate(self):
        """Validate validation configuration."""
        if self.schema_path:
            schema_file = Path(self.schema_path)
            if not schema_file.exists():
                raise ValueError(f"Schema file not found: {self.schema_path}")
            try:
                with open(schema_file) as f:
                    json.load(f)
            except json.JSONDecodeError as e:
                raise ValueError(f"Invalid JSON in schema file {self.schema_path}: {e}")

        if not 0 <= self.max_retries <= 10:
            raise ValueError(f"max_retries must be between 0 and 10, got {self.max_retries}")


@dataclass
class Step:
    """A single step in a pipeline."""
    name: str
    order: int
    prompt_template: str
    max_tokens: int = 4096
    model_override: Optional[Dict[str, Any]] = None
    validation: Optional[ValidationConfig] = None
    output_transform: Optional[str] = None
    pre_step_hooks: List[str] = field(default_factory=list)
    post_step_hooks: List[str] = field(default_factory=list)

    def validate(self):
        """Validate step configuration."""
        if not self.name:
            raise ValueError("Step name cannot be empty")
        if self.order < 0:
            raise ValueError(f"Step order must be >= 0, got {self.order}")
        if not self.prompt_template:
            raise ValueError(f"Step '{self.name}' has empty prompt_template")
        if self.max_tokens < 1:
            raise ValueError(f"Step '{self.name}' max_tokens must be >= 1")

        if self.model_override:
            model_cfg = ModelConfig(**self.model_override)
            model_cfg.validate()

        if self.validation:
            self.validation.validate()


@dataclass
class DynamicStep:
    """Configuration for dynamic (looped) steps."""
    trigger_step: int
    loop_over_key: str
    loop_step_range: Tuple[int, int]  # [start, end) inclusive
    loop_var_name: str

    def validate(self):
        """Validate dynamic step configuration."""
        if self.trigger_step < 0:
            raise ValueError(f"trigger_step must be >= 0, got {self.trigger_step}")
        if not self.loop_over_key:
            raise ValueError("loop_over_key cannot be empty")
        if len(self.loop_step_range) != 2:
            raise ValueError("loop_step_range must have 2 elements [start, end]")
        if self.loop_step_range[0] > self.loop_step_range[1]:
            raise ValueError("loop_step_range: start must be <= end")
        if not self.loop_var_name:
            raise ValueError("loop_var_name cannot be empty")


@dataclass
class BatchConfig:
    """Batch processing configuration."""
    checkpoint_enabled: bool = True
    checkpoint_dir: str = "./checkpoints"
    max_parallel_rows: int = 1
    output_format: str = "json"  # json, json_and_docx
    on_row_failure: str = "collect"  # skip, halt, collect
    max_row_errors_before_halt: int = 10

    def validate(self):
        """Validate batch configuration."""
        valid_output_formats = {"json", "json_and_docx"}
        if self.output_format not in valid_output_formats:
            raise ValueError(f"Invalid output_format: {self.output_format}")

        valid_failure_modes = {"skip", "halt", "collect"}
        if self.on_row_failure not in valid_failure_modes:
            raise ValueError(f"Invalid on_row_failure: {self.on_row_failure}")


@dataclass
class PipelineConfig:
    """Complete pipeline configuration."""
    version: str
    pipeline_id: str
    pipeline_name: str
    model_defaults: ModelConfig
    steps: List[Step]
    batch_config: BatchConfig
    input_schema: Dict[str, List[str]]
    dynamic_steps: List[DynamicStep] = field(default_factory=list)

    def validate(self):
        """Validate entire pipeline configuration (fail-fast)."""
        # Validate version
        if self.version not in {"1.0", "2.0"}:
            raise ValueError(f"Unsupported version: {self.version}")

        # Validate pipeline_id
        if not self.pipeline_id:
            raise ValueError("pipeline_id cannot be empty")
        if not self.pipeline_id.replace("-", "").replace("_", "").isalnum():
            raise ValueError(f"pipeline_id must be alphanumeric (hyphens/underscores OK): {self.pipeline_id}")

        if not self.pipeline_name:
            raise ValueError("pipeline_name cannot be empty")

        # Validate model defaults
        self.model_defaults.validate()

        # Validate steps
        if not self.steps:
            raise ValueError("Pipeline must have at least 1 step")

        step_orders = set()
        for step in self.steps:
            step.validate()
            if step.order in step_orders:
                raise ValueError(f"Duplicate step order: {step.order}")
            step_orders.add(step.order)

        # Validate steps are contiguous (0, 1, 2, ...)
        expected_orders = set(range(len(self.steps)))
        if step_orders != expected_orders:
            raise ValueError(f"Step orders must be contiguous (0, 1, 2, ...), got {sorted(step_orders)}")

        # Validate batch config
        self.batch_config.validate()

        # Validate input schema
        if not self.input_schema:
            raise ValueError("input_schema cannot be empty")
        if "required_columns" not in self.input_schema:
            raise ValueError("input_schema must have 'required_columns' key")
        if not self.input_schema["required_columns"]:
            raise ValueError("required_columns cannot be empty")

        # Validate dynamic steps
        for dyn_step in self.dynamic_steps:
            dyn_step.validate()
            if dyn_step.trigger_step >= len(self.steps):
                raise ValueError(f"Dynamic step trigger_step {dyn_step.trigger_step} out of range")
            if dyn_step.loop_step_range[1] > len(self.steps):
                raise ValueError(f"Dynamic step loop_step_range {dyn_step.loop_step_range} out of range")


def load_config(config_path: str) -> PipelineConfig:
    """Load and validate a pipeline configuration from JSON file."""
    config_file = Path(config_path).resolve()
    if not config_file.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    try:
        with open(config_file) as f:
            config_dict = json.load(f)
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid JSON in configuration file: {e}")

    # Parse model_defaults
    model_defaults_dict = config_dict.get("model_defaults", {})
    model_defaults = ModelConfig(**model_defaults_dict)

    # Parse steps - resolve schema paths relative to config file
    steps = []
    for step_dict in config_dict.get("steps", []):
        validation_dict = step_dict.get("validation")
        validation = None
        if validation_dict:
            validation_dict = validation_dict.copy()
            # Resolve schema path relative to config file directory
            if validation_dict.get("schema_path"):
                schema_path = Path(validation_dict["schema_path"])
                if not schema_path.is_absolute():
                    schema_path = (config_file.parent / schema_path).resolve()
                validation_dict["schema_path"] = str(schema_path)
            validation = ValidationConfig(**validation_dict)

        step = Step(
            name=step_dict["name"],
            order=step_dict["order"],
            prompt_template=step_dict["prompt_template"],
            max_tokens=step_dict.get("max_tokens", 4096),
            model_override=step_dict.get("model_override"),
            validation=validation,
            output_transform=step_dict.get("output_transform"),
            pre_step_hooks=step_dict.get("pre_step_hooks", []),
            post_step_hooks=step_dict.get("post_step_hooks", [])
        )
        steps.append(step)

    # Parse batch_config
    batch_config_dict = config_dict.get("batch_config", {})
    batch_config = BatchConfig(**batch_config_dict)

    # Parse dynamic_steps
    dynamic_steps = []
    for dyn_dict in config_dict.get("dynamic_steps", []):
        dyn_step = DynamicStep(
            trigger_step=dyn_dict["trigger_step"],
            loop_over_key=dyn_dict["loop_over_key"],
            loop_step_range=tuple(dyn_dict["loop_step_range"]),
            loop_var_name=dyn_dict["loop_var_name"]
        )
        dynamic_steps.append(dyn_step)

    # Create config object
    config = PipelineConfig(
        version=config_dict["version"],
        pipeline_id=config_dict["pipeline_id"],
        pipeline_name=config_dict.get("pipeline_name", ""),
        model_defaults=model_defaults,
        steps=steps,
        batch_config=batch_config,
        input_schema=config_dict.get("input_schema", {}),
        dynamic_steps=dynamic_steps
    )

    # Validate entire configuration
    config.validate()

    return config


def get_step_by_order(config: PipelineConfig, order: int) -> Optional[Step]:
    """Get a step by its order number."""
    for step in config.steps:
        if step.order == order:
            return step
    return None
