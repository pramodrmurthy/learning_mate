# Pipeline Framework - Quick Start

## Installation
```bash
cd ~/Downloads/pipeline_framework
pip install -e .
```

## Basic Usage

### 1. Create a config file (pipeline.json)
```json
{
  "version": "2.0",
  "pipeline_id": "my-pipeline",
  "pipeline_name": "My Pipeline",
  "model_defaults": {
    "provider": "bedrock",
    "model_id": "anthropic.claude-3-sonnet-20240229-v1:0"
  },
  "steps": [
    {
      "name": "Step 1",
      "order": 0,
      "prompt_template": "Process: {input}"
    }
  ],
  "input_schema": {
    "required_columns": ["id", "input"]
  }
}
```

### 2. Prepare input CSV
```csv
id,input
1,sample text
2,more text
```

### 3. Run
```bash
python -m pipeline_framework run --config pipeline.json --input input.csv
```

## What Each File Does

| File | Purpose |
|------|---------|
| `pipeline_config.py` | Load and validate configs |
| `pipeline_runner.py` | Execute pipelines |
| `checkpoint_manager.py` | Save/resume progress |
| `hook_registry.py` | Custom transformations |

## Testing
```bash
python3 run_tests.py
```

## Key Concepts

- **Step**: One LLM call with a prompt
- **Pipeline**: Sequence of steps
- **Config**: JSON file defining the pipeline
- **Checkpoint**: Save progress to resume later
- **Hook**: Custom Python function for transformations

## More Info
- See `examples/demo.py` for working code
- See `examples/assessment_pipeline.json` for example config
