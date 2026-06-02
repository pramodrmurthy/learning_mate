"""
CLI entry point for running pipelines.
"""

import argparse
import json
import sys
from pathlib import Path
from typing import List, Dict, Any

from .pipeline_config import load_config
from .pipeline_runner import PipelineRunner
from .checkpoint_manager import CheckpointManager


def load_input_csv(csv_path: str, required_columns: List[str]) -> List[Dict[str, Any]]:
    """Load input CSV file.

    Args:
        csv_path: Path to CSV file
        required_columns: Required column names

    Returns:
        List of row dictionaries

    Raises:
        FileNotFoundError: If file not found
        ValueError: If required columns missing
    """
    try:
        import pandas as pd
    except ImportError:
        raise ImportError("pandas is required for CSV loading. Install with: pip install pandas")

    csv_file = Path(csv_path)
    if not csv_file.exists():
        raise FileNotFoundError(f"CSV file not found: {csv_path}")

    df = pd.read_csv(csv_file)

    # Check required columns
    missing_columns = set(required_columns) - set(df.columns)
    if missing_columns:
        raise ValueError(f"CSV missing required columns: {missing_columns}")

    # Convert to list of dicts
    rows = df.to_dict('records')

    # Add row IDs if not present
    for idx, row in enumerate(rows):
        if 'id' not in row:
            row['id'] = idx

    return rows


def run_pipeline_cli(args):
    """Main CLI command to run a pipeline.

    Args:
        args: Parsed command-line arguments
    """
    try:
        print(f"\n{'='*60}")
        print("Pipeline Framework v1.0")
        print(f"{'='*60}\n")

        # Load configuration
        print(f"Loading config from: {args.config}")
        config = load_config(args.config)
        print(f"✓ Config loaded: {config.pipeline_name}\n")

        # Load input data
        print(f"Loading input from: {args.input}")
        input_rows = load_input_csv(args.input, config.input_schema.get("required_columns", []))
        print(f"✓ Loaded {len(input_rows)} rows\n")

        # Create checkpoint manager
        checkpoint_mgr = CheckpointManager(config.batch_config.checkpoint_dir)

        # Create runner
        runner = PipelineRunner(
            config=config,
            checkpoint_mgr=checkpoint_mgr,
        )

        # Run pipeline
        result = runner.run_batch(
            input_data=input_rows,
            run_id=args.run_id,
            resume=args.resume,
        )

        # Output results
        if args.output:
            output_file = Path(args.output)
            output_file.parent.mkdir(parents=True, exist_ok=True)

            results_dict = {
                "pipeline_id": result.pipeline_id,
                "run_id": result.run_id,
                "total_rows": result.total_rows,
                "completed_rows": result.completed_rows,
                "failed_rows": result.failed_rows,
                "row_results": [
                    {
                        "row_id": r.row_id,
                        "status": r.status,
                        "step_outputs": r.step_outputs,
                        "error": r.error,
                    }
                    for r in result.row_results
                ],
                "errors": result.errors,
            }

            with open(output_file, "w") as f:
                json.dump(results_dict, f, indent=2)

            print(f"Results saved to: {output_file}\n")

        # Exit code
        if result.failed_rows > 0 and config.batch_config.on_row_failure == "halt":
            sys.exit(1)

    except Exception as e:
        print(f"\n✗ Error: {str(e)}\n", file=sys.stderr)
        sys.exit(1)


def main():
    """Entry point for CLI."""
    parser = argparse.ArgumentParser(
        description="Content Generation Pipeline Framework",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python -m pipeline_framework run \\
    --config pipeline.json \\
    --input input.csv \\
    --output results.json

  python -m pipeline_framework run \\
    --config pipeline.json \\
    --input input.csv \\
    --resume \\
    --run-id 2026-05-31T14:30:00Z
        """,
    )

    subparsers = parser.add_subparsers(dest="command", help="Command to run")

    # Run command
    run_parser = subparsers.add_parser("run", help="Run a pipeline")
    run_parser.add_argument(
        "--config",
        required=True,
        help="Path to pipeline configuration JSON",
    )
    run_parser.add_argument(
        "--input",
        required=True,
        help="Path to input CSV file",
    )
    run_parser.add_argument(
        "--output",
        help="Path to output results JSON (optional)",
    )
    run_parser.add_argument(
        "--run-id",
        help="Run identifier (auto-generated if not provided)",
    )
    run_parser.add_argument(
        "--resume",
        action="store_true",
        help="Resume from checkpoint (requires --run-id)",
    )
    run_parser.set_defaults(func=run_pipeline_cli)

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        sys.exit(1)

    args.func(args)


if __name__ == "__main__":
    main()
