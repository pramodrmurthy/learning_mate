"""
Main pipeline execution engine.
Orchestrates step execution, validation, retry logic, and checkpointing.
"""

import json
import re
from typing import Dict, Any, List, Optional, Tuple
from datetime import datetime
from dataclasses import dataclass

try:
    import jsonschema
except ImportError:
    jsonschema = None

from .pipeline_config import PipelineConfig, Step
from .checkpoint_manager import CheckpointManager, CheckpointData
from .hook_registry import HookRegistry


class ExecutionError(Exception):
    """Raised when a pipeline step fails."""
    pass


class ValidationError(Exception):
    """Raised when output validation fails."""
    pass


@dataclass
class StepResult:
    """Result of executing a single step."""
    step_name: str
    step_order: int
    output: str
    is_valid: bool
    attempts: int
    error: Optional[str] = None


@dataclass
class RowResult:
    """Result of processing a single input row."""
    row_id: str
    step_outputs: Dict[str, str]
    step_results: List[StepResult]
    status: str  # completed, failed, skipped
    error: Optional[str] = None


@dataclass
class ExecutionResult:
    """Result of executing entire batch."""
    pipeline_id: str
    run_id: str
    total_rows: int
    completed_rows: int
    failed_rows: int
    row_results: List[RowResult]
    errors: List[Dict[str, Any]]


class PipelineRunner:
    """Executes a pipeline on input data with retry, validation, and checkpoint support."""

    def __init__(
        self,
        config: PipelineConfig,
        model_invoker_fn=None,  # Function to invoke models
        checkpoint_mgr: Optional[CheckpointManager] = None,
    ):
        """Initialize pipeline runner.

        Args:
            config: PipelineConfig object
            model_invoker_fn: Function to call models (signature: invoke_model(model_config, prompt, **kwargs))
            checkpoint_mgr: CheckpointManager instance (created if not provided)
        """
        self.config = config
        self.model_invoker = model_invoker_fn or self._mock_invoker
        self.checkpoint_mgr = checkpoint_mgr or CheckpointManager(config.batch_config.checkpoint_dir)
        self.hook_registry = HookRegistry

    def _mock_invoker(self, model_config: Dict[str, Any], prompt: str, **kwargs) -> str:
        """Mock model invoker for testing (returns summarized prompt)."""
        return f"[Mock response from {model_config['model_id']}]\nInput length: {len(prompt)} chars"

    def run_batch(
        self,
        input_data: List[Dict[str, Any]],
        run_id: Optional[str] = None,
        resume: bool = False,
    ) -> ExecutionResult:
        """Execute pipeline on a batch of input rows.

        Args:
            input_data: List of row dictionaries
            run_id: Run identifier (auto-generated if not provided)
            resume: If True, resume from last checkpoint

        Returns:
            ExecutionResult with all results and errors
        """
        # Create or load checkpoint
        checkpoint = None
        if resume:
            checkpoint = self.checkpoint_mgr.load_checkpoint(
                self.config.pipeline_id,
                run_id,
            )
            if not checkpoint:
                print(f"No checkpoint found for pipeline {self.config.pipeline_id} run {run_id}")
                resume = False

        if not checkpoint:
            checkpoint = self.checkpoint_mgr.create_checkpoint(
                pipeline_id=self.config.pipeline_id,
                run_id=run_id,
                total_rows=len(input_data),
            )

        completed_rows = checkpoint.completed_row_ids
        row_results = []
        errors = []

        print(f"\n{'='*60}")
        print(f"Pipeline: {self.config.pipeline_name}")
        print(f"Run ID: {checkpoint.run_id}")
        print(f"Total rows: {len(input_data)}")
        print(f"Resume mode: {resume}")
        print(f"{'='*60}\n")

        for idx, row in enumerate(input_data):
            row_id = str(row.get("id", idx))

            if row_id in completed_rows:
                print(f"Row {row_id}: SKIPPED (already completed)")
                continue

            try:
                print(f"Row {row_id}: Processing...")
                row_result = self.run_row(row, checkpoint)
                row_results.append(row_result)

                # Update checkpoint
                self.checkpoint_mgr.update_checkpoint_row(
                    checkpoint,
                    row_id,
                    row_result.step_outputs,
                )
                self.checkpoint_mgr.save_checkpoint(checkpoint)

                print(f"Row {row_id}: ✓ COMPLETED")

            except Exception as e:
                error_msg = str(e)
                print(f"Row {row_id}: ✗ FAILED - {error_msg}")

                self.checkpoint_mgr.add_checkpoint_error(
                    checkpoint,
                    row_id,
                    "pipeline",
                    error_msg,
                )

                if self.config.batch_config.on_row_failure == "halt":
                    raise

                # Skip row and continue
                row_result = RowResult(
                    row_id=row_id,
                    step_outputs={},
                    step_results=[],
                    status="failed",
                    error=error_msg,
                )
                row_results.append(row_result)
                errors.append({"row_id": row_id, "error": error_msg})

                self.checkpoint_mgr.save_checkpoint(checkpoint)

        # Final report
        completed_count = len([r for r in row_results if r.status == "completed"])
        failed_count = len([r for r in row_results if r.status == "failed"])

        print(f"\n{'='*60}")
        print(f"Batch Complete!")
        print(f"  Completed: {completed_count}")
        print(f"  Failed: {failed_count}")
        print(f"  Progress: {self.checkpoint_mgr.get_checkpoint_progress(checkpoint)}")
        print(f"{'='*60}\n")

        # Archive checkpoint if all rows completed
        if len(completed_rows) + completed_count == len(input_data):
            self.checkpoint_mgr.archive_checkpoint(checkpoint)
            print("Checkpoint archived.\n")

        return ExecutionResult(
            pipeline_id=self.config.pipeline_id,
            run_id=checkpoint.run_id,
            total_rows=len(input_data),
            completed_rows=completed_count,
            failed_rows=failed_count,
            row_results=row_results,
            errors=errors,
        )

    def run_row(self, row: Dict[str, Any], checkpoint: Optional[CheckpointData] = None) -> RowResult:
        """Process a single row through all pipeline steps.

        Args:
            row: Input row dictionary
            checkpoint: Optional checkpoint to store dynamic state

        Returns:
            RowResult with step outputs and status
        """
        step_outputs = {}
        step_results = []

        # Load prior step outputs from checkpoint if resuming
        row_id = str(row.get("id", "unknown"))
        if checkpoint and row_id in checkpoint.row_outputs:
            step_outputs = checkpoint.row_outputs[row_id].copy()

        try:
            for step in sorted(self.config.steps, key=lambda s: s.order):
                result = self.execute_step(
                    step=step,
                    row_data=row,
                    prior_outputs=step_outputs,
                    checkpoint=checkpoint,
                    row_id=row_id,
                )
                step_outputs[step.name] = result.output
                step_results.append(result)

            return RowResult(
                row_id=row_id,
                step_outputs=step_outputs,
                step_results=step_results,
                status="completed",
            )

        except Exception as e:
            raise ExecutionError(f"Row {row_id} failed: {str(e)}")

    def execute_step(
        self,
        step: Step,
        row_data: Dict[str, Any],
        prior_outputs: Dict[str, str],
        checkpoint: Optional[CheckpointData] = None,
        row_id: str = "unknown",
    ) -> StepResult:
        """Execute a single step with retry and validation.

        Args:
            step: Step configuration
            row_data: Input row
            prior_outputs: Outputs from prior steps
            checkpoint: Optional checkpoint
            row_id: Row identifier

        Returns:
            StepResult with output and metadata
        """
        output = None
        attempts = 0
        max_retries = step.validation.max_retries if step.validation else 3

        for attempt in range(max_retries + 1):
            attempts = attempt + 1

            try:
                # Resolve prompt template
                prompt = self._resolve_template(
                    step.prompt_template,
                    row_data,
                    prior_outputs,
                )

                # Invoke model
                model_config = self._get_model_config(step)
                output = self.model_invoker(
                    model_config=model_config,
                    prompt=prompt,
                    max_tokens=step.max_tokens,
                )

                # Validate output
                if step.validation:
                    is_valid = self._validate_output(output, step.validation.schema_path)
                    if not is_valid:
                        if attempt < max_retries:
                            print(f"  Step {step.name}: Validation failed (attempt {attempt + 1}/{max_retries + 1}), retrying...")
                            continue
                        else:
                            raise ValidationError(f"Validation failed after {max_retries + 1} attempts")

                # Transform output
                if step.output_transform:
                    output = self._apply_output_transform(
                        step.output_transform,
                        output,
                        row_data,
                        prior_outputs,
                    )

                # Success
                break

            except Exception as e:
                if attempt < max_retries:
                    continue
                raise

        return StepResult(
            step_name=step.name,
            step_order=step.order,
            output=output or "",
            is_valid=True,
            attempts=attempts,
        )

    def _resolve_template(
        self,
        template: str,
        row_data: Dict[str, Any],
        prior_outputs: Dict[str, str],
    ) -> str:
        """Substitute placeholders in prompt template.

        Supports:
        - {column_name} → value from row_data
        - {prompt_STEP_NAME} → output from prior step by name
        - {prompt_N} → output from prior step by order (N = step order)
        """
        result = template

        # Substitute row data
        for key, value in row_data.items():
            placeholder = f"{{{key}}}"
            result = result.replace(placeholder, str(value))

        # Substitute prior step outputs by name
        for step_name, output in prior_outputs.items():
            placeholder = f"{{prompt_{step_name}}}"
            result = result.replace(placeholder, str(output))

        # Also support prompt_0_output, prompt_1_output, etc. by matching step order
        for step_order_idx, (step_name, output) in enumerate(prior_outputs.items()):
            # Find which step number this output corresponds to
            for step in self.config.steps:
                if step.name == step_name:
                    placeholder_by_order = f"{{prompt_{step.order}_output}}"
                    result = result.replace(placeholder_by_order, str(output))
                    break

        # Check for unresolved placeholders (must be alphanumeric/underscore)
        unresolved = re.findall(r'\{([a-zA-Z_][a-zA-Z0-9_]*)\}', result)
        if unresolved:
            raise ValueError(f"Unresolved placeholders in template: {unresolved}")

        return result

    def _validate_output(self, output: str, schema_path: Optional[str]) -> bool:
        """Validate output against JSON schema.

        Args:
            output: Output to validate
            schema_path: Path to JSON schema file

        Returns:
            True if valid, False otherwise
        """
        if not schema_path:
            return True  # No schema, pass validation

        try:
            # At minimum, verify output is valid JSON
            data = json.loads(output)

            # If jsonschema is available, validate against schema
            if jsonschema:
                with open(schema_path) as f:
                    schema = json.load(f)
                jsonschema.validate(data, schema)
            else:
                # Just check it's valid JSON
                pass

            return True

        except (json.JSONDecodeError, FileNotFoundError) as e:
            print(f"  Validation error: {str(e)}")
            return False
        except Exception as e:
            if jsonschema:
                print(f"  Validation error: {str(e)}")
                return False
            # If jsonschema not available and output is valid JSON, pass
            return True

    def _apply_output_transform(
        self,
        transform_name: str,
        output: str,
        row_data: Dict[str, Any],
        prior_outputs: Dict[str, str],
    ) -> str:
        """Apply output transformation hook.

        Args:
            transform_name: Name of registered hook
            output: Output to transform
            row_data: Input row
            prior_outputs: Prior step outputs

        Returns:
            Transformed output
        """
        hook = self.hook_registry.get(transform_name)
        return hook(output, row_data, prior_outputs)

    def _get_model_config(self, step: Step) -> Dict[str, Any]:
        """Get model configuration for a step (with overrides).

        Args:
            step: Step configuration

        Returns:
            Model configuration dict
        """
        config = {
            "provider": self.config.model_defaults.provider,
            "model_id": self.config.model_defaults.model_id,
            "temperature": self.config.model_defaults.temperature,
        }

        if step.model_override:
            config.update(step.model_override)

        return config
