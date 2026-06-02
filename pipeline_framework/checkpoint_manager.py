"""
Checkpoint manager for saving and resuming pipeline progress.
Handles batch interruption and recovery.
"""

import json
from pathlib import Path
from datetime import datetime
from typing import Dict, Set, Any, Optional, List
from dataclasses import asdict, dataclass, field


@dataclass
class CheckpointData:
    """Checkpoint state snapshot."""
    pipeline_id: str
    run_id: str
    started_at: str
    last_updated_at: str
    total_rows: int
    completed_row_ids: Set[str] = field(default_factory=set)
    row_outputs: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    dynamic_loop_state: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    errors: List[Dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        """Convert to JSON-serializable dictionary."""
        return {
            "pipeline_id": self.pipeline_id,
            "run_id": self.run_id,
            "started_at": self.started_at,
            "last_updated_at": self.last_updated_at,
            "total_rows": self.total_rows,
            "completed_row_ids": sorted(list(self.completed_row_ids)),
            "row_outputs": self.row_outputs,
            "dynamic_loop_state": self.dynamic_loop_state,
            "errors": self.errors,
        }

    @staticmethod
    def from_dict(data: Dict[str, Any]) -> "CheckpointData":
        """Create from dictionary."""
        return CheckpointData(
            pipeline_id=data["pipeline_id"],
            run_id=data["run_id"],
            started_at=data["started_at"],
            last_updated_at=data["last_updated_at"],
            total_rows=data["total_rows"],
            completed_row_ids=set(data.get("completed_row_ids", [])),
            row_outputs=data.get("row_outputs", {}),
            dynamic_loop_state=data.get("dynamic_loop_state", {}),
            errors=data.get("errors", []),
        )


class CheckpointManager:
    """Manages checkpoint save/load for batch operations."""

    def __init__(self, checkpoint_dir: str = "./checkpoints"):
        """Initialize checkpoint manager.

        Args:
            checkpoint_dir: Directory to store checkpoint files
        """
        self.checkpoint_dir = Path(checkpoint_dir)
        self.checkpoint_dir.mkdir(parents=True, exist_ok=True)

    def create_checkpoint(
        self,
        pipeline_id: str,
        run_id: Optional[str] = None,
        total_rows: int = 0,
    ) -> CheckpointData:
        """Create a new checkpoint.

        Args:
            pipeline_id: Unique pipeline identifier
            run_id: Run identifier (auto-generated if not provided)
            total_rows: Total number of rows to process

        Returns:
            CheckpointData object
        """
        if not run_id:
            run_id = datetime.utcnow().isoformat() + "Z"

        now = datetime.utcnow().isoformat() + "Z"

        return CheckpointData(
            pipeline_id=pipeline_id,
            run_id=run_id,
            started_at=now,
            last_updated_at=now,
            total_rows=total_rows,
        )

    def save_checkpoint(self, checkpoint: CheckpointData) -> Path:
        """Save checkpoint to disk.

        Args:
            checkpoint: CheckpointData to save

        Returns:
            Path to saved checkpoint file
        """
        checkpoint_file = self.checkpoint_dir / f"{checkpoint.pipeline_id}_{checkpoint.run_id}.json"

        # Write to temporary file first, then rename (atomic)
        temp_file = checkpoint_file.with_suffix(".tmp")

        checkpoint.last_updated_at = (datetime.utcnow().isoformat() + "Z")

        with open(temp_file, "w") as f:
            json.dump(checkpoint.to_dict(), f, indent=2)

        temp_file.replace(checkpoint_file)
        return checkpoint_file

    def load_checkpoint(self, pipeline_id: str, run_id: str) -> Optional[CheckpointData]:
        """Load checkpoint from disk.

        Args:
            pipeline_id: Unique pipeline identifier
            run_id: Run identifier

        Returns:
            CheckpointData if found, None otherwise
        """
        checkpoint_file = self.checkpoint_dir / f"{pipeline_id}_{run_id}.json"

        if not checkpoint_file.exists():
            return None

        try:
            with open(checkpoint_file) as f:
                data = json.load(f)
            return CheckpointData.from_dict(data)
        except (json.JSONDecodeError, KeyError) as e:
            raise ValueError(f"Invalid checkpoint file {checkpoint_file}: {e}")

    def update_checkpoint_row(
        self,
        checkpoint: CheckpointData,
        row_id: str,
        step_outputs: Dict[str, Any],
    ) -> None:
        """Update checkpoint with completed row.

        Args:
            checkpoint: CheckpointData to update
            row_id: Row identifier
            step_outputs: Dictionary of {step_name: output}
        """
        checkpoint.completed_row_ids.add(row_id)
        checkpoint.row_outputs[row_id] = step_outputs
        checkpoint.last_updated_at = (datetime.utcnow().isoformat() + "Z")

    def add_checkpoint_error(
        self,
        checkpoint: CheckpointData,
        row_id: str,
        step_name: str,
        error: str,
    ) -> None:
        """Record an error in checkpoint.

        Args:
            checkpoint: CheckpointData to update
            row_id: Row identifier
            step_name: Step name
            error: Error message
        """
        checkpoint.errors.append({
            "row_id": row_id,
            "step": step_name,
            "error": error,
            "timestamp": datetime.utcnow().isoformat() + "Z",
        })
        checkpoint.last_updated_at = (datetime.utcnow().isoformat() + "Z")

    def archive_checkpoint(self, checkpoint: CheckpointData) -> Path:
        """Move completed checkpoint to archive.

        Args:
            checkpoint: CheckpointData to archive

        Returns:
            Path to archived checkpoint
        """
        original_file = self.checkpoint_dir / f"{checkpoint.pipeline_id}_{checkpoint.run_id}.json"
        archive_dir = self.checkpoint_dir / "archive"
        archive_dir.mkdir(parents=True, exist_ok=True)

        archive_file = archive_dir / f"{checkpoint.pipeline_id}_{checkpoint.run_id}.json"

        if original_file.exists():
            original_file.rename(archive_file)

        return archive_file

    def list_active_checkpoints(self, pipeline_id: str) -> List[Path]:
        """List active (non-archived) checkpoints for a pipeline.

        Args:
            pipeline_id: Unique pipeline identifier

        Returns:
            List of checkpoint file paths
        """
        checkpoints = list(self.checkpoint_dir.glob(f"{pipeline_id}_*.json"))
        return [c for c in checkpoints if c.parent.name != "archive"]

    def get_checkpoint_progress(self, checkpoint: CheckpointData) -> str:
        """Get human-readable progress string.

        Args:
            checkpoint: CheckpointData

        Returns:
            Progress string like "3/10 rows completed"
        """
        completed = len(checkpoint.completed_row_ids)
        return f"{completed}/{checkpoint.total_rows} rows completed"
