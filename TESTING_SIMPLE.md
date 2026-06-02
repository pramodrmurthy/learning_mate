# Quick Testing Guide

## Test Everything (Recommended)
```bash
cd ~/Downloads/pipeline_framework
python3 run_tests.py
```

Expected: `✓ ALL TESTS PASSED`

## Test Individual Components

### Test 1: Config Loading
```bash
python3 -c "
from pipeline_framework import load_config
config = load_config('examples/assessment_pipeline.json')
print('✓ Config loaded:', config.pipeline_name)
"
```

### Test 2: Demo Pipeline
```bash
cd examples
python3 demo.py
```

### Test 3: Checkpoint/Resume
```bash
python3 -c "
from pipeline_framework import load_config, PipelineRunner, CheckpointManager
import pandas as pd

config = load_config('examples/assessment_pipeline.json')
df = pd.read_csv('examples/sample_input.csv')
rows = df.to_dict('records')

# First run
checkpoint_mgr = CheckpointManager('../checkpoints')
runner = PipelineRunner(config, checkpoint_mgr=checkpoint_mgr)
result1 = runner.run_batch(rows, run_id='test')
print(f'First run: {result1.completed_rows} completed')

# Resume
result2 = runner.run_batch(rows, run_id='test', resume=True)
print(f'Resume: {result2.completed_rows} completed (should be 0)')
"
```

### Test 4: CLI
```bash
cd examples
python3 -m pipeline_framework run \
  --config assessment_pipeline.json \
  --input sample_input.csv \
  --output /tmp/results.json

cat /tmp/results.json
```

## What Gets Tested
- Config validation
- Placeholder resolution
- Hook system
- Checkpoint creation
- CSV loading
- End-to-end pipeline

## Troubleshooting

| Issue | Fix |
|-------|-----|
| ModuleNotFoundError: pandas | `pip3 install pandas` |
| Schema file not found | Run from `/Downloads/pipeline_framework` |
| Tests fail | Ensure all files exist in correct locations |
