# Technical Design Document: Declarative Content Generation Pipeline Framework

**Author:** Design Review  
**Date:** May 2026  
**Status:** Draft  
**Version:** 1.0

---

## Executive Summary

This document proposes a **Declarative Pipeline Framework** that decouples pipeline orchestration logic from configuration. The framework reduces new pipeline development from 2-3 weeks to 3-5 days by providing a reusable execution engine, configuration-driven step execution, built-in retry/validation logic, checkpoint/resume for batch operations, and extensibility hooks for custom logic.

The framework integrates seamlessly with the existing `model_invoker.py` multi-provider layer and is designed to support gradual migration of the 17 existing prompt chains without requiring code changes.

---

## 1. High-Level Architecture and Key Abstractions

### 1.1 Three-Layer Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  CONFIG LAYER                                               │
│  JSON configuration files defining pipeline logic           │
│  (no Python code changes needed)                            │
└─────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────┐
│  ENGINE LAYER                                               │
│  PipelineRunner: orchestrates step execution,               │
│  validation, retry, checkpointing, transformations          │
└─────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────┐
│  INTEGRATION LAYER                                          │
│  Existing model_invoker.py (Azure, AWS, Google)             │
│  Existing JSON schema validation (jsonschema + CTK)         │
│  Existing hook registry for custom transformers             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Core Abstractions

#### Pipeline
- A directed sequence of execution Steps
- Operates on rows of input data (from CSV/spreadsheet)
- For each row: ingest → execute steps → validate → transform → export

#### Step
- A single prompt-to-model invocation
- Has input (prior step outputs + row data), prompt template, model config, validation, and output transformation
- Steps are ordered; Step N+1 can reference `{prompt_N_output}` in its template
- Optional: step can declare it is loopable (repeats N times based on runtime data)

#### Execution Model (per input row)
```
row_data → [Step 0] → [Step 1] → [Step 2] → ... → [Step N]
           output_0   output_1   output_2        output_N
           
Each step:
  1. Merge row_data + prior outputs into prompt template
  2. Call model_invoker.invoke_model()
  3. Validate output against JSON schema
  4. If invalid: retry up to N times with error appended to prompt
  5. If valid: transform output (via custom hook if specified)
  6. Pass to next step as {prompt_X_output}
```

#### Checkpoint State
- Serialized row-by-row progress saved after each row completes
- Includes: completed row IDs, all step outputs per row, any dynamic loop counts
- On resume: skip completed rows, restart from the last incomplete step

---

## 2. Configuration Schema Design

### 2.1 Configuration Structure

Pipelines are defined in JSON files that extend the existing prompt-chain format. The schema is validated at **load time**, not runtime, to catch errors early.

```json
{
  "version": "2.0",
  "pipeline_id": "reading-comprehension-grade-3-5",
  "pipeline_name": "Reading Comprehension Lesson Generator (Grades 3-5)",
  
  "model_defaults": {
    "provider": "bedrock",
    "model_id": "anthropic.claude-3-sonnet-20240229-v1:0",
    "temperature": 0.7,
    "max_tokens": 4096
  },
  
  "batch_config": {
    "checkpoint_enabled": true,
    "checkpoint_dir": "./checkpoints",
    "max_parallel_rows": 1,
    "output_format": "json_and_docx"
  },
  
  "steps": [
    {
      "name": "Content Analysis",
      "order": 0,
      "prompt_template": "You are an assessment expert. Analyze this lesson...\n{lesson_context}",
      "max_tokens": 4000,
      "model_override": null,
      "validation": {
        "schema_path": "schemas/content-analysis.schema.json",
        "repair_enabled": true,
        "max_retries": 3
      },
      "output_transform": null
    },
    {
      "name": "Generate Assessment Items",
      "order": 1,
      "prompt_template": "Using the analysis from the prior step:\n{prompt_0_output}\n\nNow generate 29 MCQ items for:\n{lesson_context}",
      "max_tokens": 20000,
      "model_override": {
        "provider": "azure",
        "model_id": "gpt-4-turbo"
      },
      "validation": {
        "schema_path": "schemas/assessment-items.schema.json",
        "repair_enabled": true,
        "max_retries": 5
      },
      "output_transform": "normalize_assessment_items"
    }
  ],
  
  "dynamic_steps": [
    {
      "trigger_step": 0,
      "loop_over_key": "segment_count",
      "loop_step_range": [1, 3],
      "loop_var_name": "segment_index"
    }
  ],
  
  "input_schema": {
    "required_columns": [
      "lesson_code",
      "about",
      "LQ",
      "LOs",
      "vocab",
      "standards",
      "manuscript"
    ]
  }
}
```

### 2.2 Schema Validation Strategy

**Load Time (sync, fail fast):**
- Validate JSON structure against a metaschema
- Check all referenced schema files exist and are valid JSON Schema
- Validate that `model_override` providers are known
- Validate that referenced `output_transform` hooks are registered

**Runtime (per row, with recovery):**
- Validate each step's output against its schema
- If invalid: append error message to prompt, retry
- If max retries exceeded: log error, skip row (or halt batch depending on config)

### 2.3 Template Placeholder Resolution

Placeholders in prompts use this syntax:
- `{column_name}` — references input CSV column
- `{prompt_N_output}` — references prior step's output (N = step order)
- `{segment_index}` — for looped steps, the loop iteration variable

Resolution is top-down: input columns → prior outputs → loop variables. If unresolved, raise error at template parse time.

---

## 3. Execution Engine Design

### 3.1 PipelineRunner Class (Pseudocode)

```python
class PipelineRunner:
    def __init__(self, config: PipelineConfig, checkpoint_mgr: CheckpointManager):
        self.config = config
        self.checkpoint_mgr = checkpoint_mgr
        self.hook_registry = load_hooks()
    
    def run_batch(self, input_dataframe: pd.DataFrame) -> ExecutionResult:
        """Process all rows, with checkpoint/resume support."""
        
        # Load checkpoint if exists
        checkpoint = self.checkpoint_mgr.load(self.config.pipeline_id)
        completed_rows = checkpoint.completed_row_ids if checkpoint else set()
        
        results = []
        for idx, row in input_dataframe.iterrows():
            if row['id'] in completed_rows:
                continue  # Skip already processed
            
            row_result = self.run_row(row)
            results.append(row_result)
            
            # Save checkpoint after each row
            self.checkpoint_mgr.save(
                pipeline_id=self.config.pipeline_id,
                completed_rows=completed_rows | {row['id']},
                outputs=row_result.step_outputs
            )
        
        return ExecutionResult(results=results, errors=[])
    
    def run_row(self, row: dict) -> RowResult:
        """Process a single row through all steps."""
        
        step_outputs = {}
        
        for step in self.config.steps:
            step_output = self.execute_step(
                step=step,
                row_data=row,
                prior_outputs=step_outputs
            )
            step_outputs[step.name] = step_output
        
        return RowResult(
            row_id=row.get('id'),
            step_outputs=step_outputs,
            status='completed'
        )
    
    def execute_step(self, step: Step, row_data: dict, prior_outputs: dict) -> str:
        """Execute a single step with retry logic."""
        
        # Resolve prompt template
        prompt = self.resolve_template(
            template=step.prompt_template,
            row_data=row_data,
            prior_outputs=prior_outputs
        )
        
        # Invoke model
        for attempt in range(step.validation.max_retries + 1):
            response = invoke_model(
                model_config={
                    'provider': step.model_override.get('provider') 
                               or self.config.model_defaults.provider,
                    'model_id': step.model_override.get('model_id')
                               or self.config.model_defaults.model_id
                },
                prompt=prompt,
                max_tokens=step.max_tokens
            )
            
            # Validate response
            is_valid = self.validate_output(response, step.validation.schema_path)
            
            if is_valid:
                break
            
            if attempt < step.validation.max_retries:
                # Append error to prompt and retry
                prompt += f"\n\nValidation error: {is_valid.error}\nPlease correct and retry."
            else:
                # Max retries exceeded
                raise ValidationError(f"Step {step.name} failed after {attempt+1} attempts")
        
        # Transform output
        if step.output_transform:
            hook = self.hook_registry.get(step.output_transform)
            response = hook(response, row_data, prior_outputs)
        
        return response
    
    def resolve_template(self, template: str, row_data: dict, prior_outputs: dict) -> str:
        """Substitute placeholders: {column}, {prompt_N_output}, {segment_index}."""
        result = template
        
        # Substitute row data
        for key, value in row_data.items():
            result = result.replace(f"{{{key}}}", str(value))
        
        # Substitute prior step outputs
        for step_name, output in prior_outputs.items():
            result = result.replace(f"{{prompt_{step_name}}}", str(output))
        
        # Check for unresolved placeholders
        if '{' in result and '}' in result:
            raise ValueError(f"Unresolved placeholder in template: {result}")
        
        return result
    
    def validate_output(self, output: str, schema_path: str) -> bool:
        """Validate output against JSON Schema."""
        schema = load_schema(schema_path)
        try:
            # Parse output as JSON
            data = json.loads(output)
            # Validate against schema
            jsonschema.validate(data, schema)
            return True
        except (json.JSONDecodeError, jsonschema.ValidationError) as e:
            return False  # Will trigger retry
```

### 3.2 Dynamic Step Count (Multi-Segment Pipelines)

For pipelines where the number of steps is not known until runtime:

1. **Step 0** executes normally, returns output with a key (e.g., `segment_count: 3`)
2. **DynamicStep config** specifies:
   - `trigger_step`: which step sets the loop variable
   - `loop_over_key`: the key in that step's output (e.g., "segment_count")
   - `loop_step_range`: which steps to loop (e.g., [1, 3])
   - `loop_var_name`: placeholder name (e.g., "segment_index")
3. **Engine behavior**: Steps 1-3 execute once per segment, with `{segment_index}` = 0, 1, 2, ...

**Example:**
```json
"dynamic_steps": [
  {
    "trigger_step": 0,
    "loop_over_key": "video_count",
    "loop_step_range": [1, 4],
    "loop_var_name": "video_index"
  }
]
```

If Step 0 returns `{"video_count": 3, ...}`, Steps 1-4 execute 3 times each with `{video_index}` = 0, 1, 2.

### 3.3 Error Handling

| Error Type | Handling |
|-----------|----------|
| Config validation (load time) | Fail immediately, show user which field is invalid |
| Model API failure | Retry up to 3 times with exponential backoff; if all fail, log and skip row |
| Output validation failure | Retry with error appended to prompt, up to max_retries |
| Max retries exceeded | Skip row, log error, continue batch |
| Unresolved placeholder | Fail row immediately (likely a config bug) |
| CSV column missing | Fail at batch start before processing any rows |

---

## 4. Extensibility / Hook Mechanism

### 4.1 Hook Registry Pattern

Developers can inject custom Python logic at three points without modifying the engine:

```python
class HookRegistry:
    _hooks = {}
    
    @staticmethod
    def register(hook_name: str, hook_func: callable):
        """Register a custom hook function."""
        HookRegistry._hooks[hook_name] = hook_func
    
    @staticmethod
    def get(hook_name: str) -> callable:
        """Retrieve a registered hook by name."""
        if hook_name not in HookRegistry._hooks:
            raise ValueError(f"Unknown hook: {hook_name}")
        return HookRegistry._hooks[hook_name]
```

### 4.2 Hook Types

#### A. Output Transformer Hook
Runs after a step's output is validated, before passing to the next step.

**Use case:** Normalize a step's JSON output (fix hallucinations, rename keys, enforce types)

```python
def normalize_assessment_items(output: str, row_data: dict, prior_outputs: dict) -> str:
    """Transform raw LLM output into a canonical format."""
    items = json.loads(output)
    
    # Enforce exactly 29 items
    if len(items['questionitems']) != 29:
        items['questionitems'] = items['questionitems'][:29]
    
    # Rename LLM keys to canonical names
    for item in items['questionitems']:
        if 'rationale' in item:
            item['answerexplanation'] = item.pop('rationale')
    
    return json.dumps(items)

HookRegistry.register('normalize_assessment_items', normalize_assessment_items)
```

#### B. Pre-Step Hook
Runs before a step executes, to inject computed variables into the prompt context.

**Use case:** Compute derived variables (e.g., reading level, vocabulary frequency)

```python
def inject_reading_level(row_data: dict, prior_outputs: dict) -> dict:
    """Compute reading level and add to row data."""
    manuscript = row_data.get('manuscript', '')
    reading_level = estimate_reading_level(manuscript)
    return {'reading_level': reading_level, **row_data}

HookRegistry.register('inject_reading_level', inject_reading_level)
```

In config:
```json
{
  "name": "Generate Items",
  "pre_step_hooks": ["inject_reading_level"],
  ...
}
```

#### C. Post-Step Hook
Runs after output transformation, for logging, metrics, or conditional step skipping.

**Use case:** Track metrics, validate cross-row consistency

```python
def check_vocabulary_reuse(output: str, row_data: dict, all_prior_rows: list) -> bool:
    """Verify vocabulary not reused across rows in batch."""
    vocab_used = extract_vocab(output)
    for prior_row_output in all_prior_rows:
        prior_vocab = extract_vocab(prior_row_output)
        overlap = vocab_used & prior_vocab
        if overlap:
            print(f"Warning: vocab reuse detected: {overlap}")
    return True  # Continue to next step

HookRegistry.register('check_vocabulary_reuse', check_vocabulary_reuse)
```

### 4.3 Hook Registration File

For each content type, create a `hooks.py`:

```python
# content_types/reading_comprehension/hooks.py

from pipeline_framework import HookRegistry

def normalize_rc_output(output: str, row_data: dict, prior_outputs: dict) -> str:
    """RC-specific output normalization."""
    # ... implementation ...
    return normalized_output

def inject_grade_context(row_data: dict, prior_outputs: dict) -> dict:
    """Add grade-level reading expectations."""
    # ... implementation ...
    return enriched_row_data

# Register on module load
HookRegistry.register('normalize_rc_output', normalize_rc_output)
HookRegistry.register('inject_grade_context', inject_grade_context)
```

Then in the config, simply reference by name:
```json
{
  "steps": [
    {
      "name": "Normalize Output",
      "output_transform": "normalize_rc_output"
    }
  ]
}
```

---

## 5. Checkpoint and Recovery Strategy

### 5.1 Checkpoint Format

Checkpoints are JSON files saved to `./checkpoints/{pipeline_id}_{run_id}.json` after each row completes.

```json
{
  "pipeline_id": "reading-comprehension-grade-3-5",
  "run_id": "2026-05-31T14:30:00Z",
  "started_at": "2026-05-31T14:30:00Z",
  "last_updated_at": "2026-05-31T14:35:22Z",
  "total_rows": 50,
  "completed_row_ids": [1, 2, 3, 5, 6, 7],
  "row_outputs": {
    "1": {
      "step_0": "{ ... analysis JSON ... }",
      "step_1": "{ ... generated items JSON ... }",
      "segment_count": 3
    },
    "2": { ... }
  },
  "dynamic_loop_state": {
    "row_1": {
      "segment_count": 3,
      "current_segment": 2
    }
  },
  "errors": [
    {
      "row_id": 4,
      "step": "Generate Items",
      "error": "Validation failed after 5 retries",
      "timestamp": "2026-05-31T14:34:15Z"
    }
  ]
}
```

### 5.2 Checkpoint Lifecycle

**On batch start:**
1. Check if checkpoint file exists for this pipeline + run_id
2. If exists, load completed row IDs and prior outputs
3. If not, start fresh with empty checkpoint

**During batch execution:**
1. After each row completes, append row ID to `completed_row_ids`
2. Store all step outputs in `row_outputs[row_id]`
3. Write entire checkpoint file to disk (atomic write with temp file + rename)

**On resume:**
1. Load checkpoint file
2. Skip any rows in `completed_row_ids`
3. For partially completed rows (e.g., step 2 of 5 failed), restart from step 2

**On final completion:**
1. Move checkpoint to archive: `./checkpoints/archive/{pipeline_id}_{run_id}.json`
2. Export final outputs to deliverable format (JSON + DOCX + ZIP)

### 5.3 Resumption Flow

```python
def resume_batch(pipeline_id: str, run_id: str, input_dataframe: pd.DataFrame):
    checkpoint = load_checkpoint(pipeline_id, run_id)
    
    if not checkpoint:
        print(f"No checkpoint found for {pipeline_id}/{run_id}")
        return
    
    completed_rows = set(checkpoint['completed_row_ids'])
    partial_row = checkpoint.get('partial_row_id')
    last_completed_step = checkpoint.get('last_completed_step_for_partial_row', 0)
    
    for idx, row in input_dataframe.iterrows():
        if row['id'] in completed_rows:
            continue
        
        if row['id'] == partial_row:
            # Resume from last completed step + 1
            row_result = run_row_from_step(row, start_step=last_completed_step + 1)
        else:
            # Start fresh
            row_result = run_row(row)
        
        update_checkpoint(pipeline_id, run_id, row['id'], row_result.step_outputs)
```

### 5.4 Portability Considerations

**V1 (local checkpoint only):**
- Checkpoint files stored as JSON on local disk
- Human-readable, easy to inspect and debug
- Single-machine only; not portable across environments

**V2 (future, optional):**
- Support S3/cloud checkpoint storage
- Support serialization of complex Python objects (pickle safe format)
- Multi-machine coordination via atomic operations

---

## 6. Migration Path for Existing Pipelines

### 6.1 Compatibility Layer

The new framework is designed to accept the **existing prompt chain JSON format** with minimal changes.

**Existing format (17 chains today):**
```json
{
  "version": "1.0",
  "prompts_chain": [
    {
      "name": "Step 1",
      "content": "...",
      "order": 0,
      "max_tokens": 4000
    }
  ]
}
```

**New format (compatible, backward-compatible parser):**
```json
{
  "version": "2.0",  // Bumped version
  "pipeline_id": "auto-generated-from-filename",
  "steps": [ ... ]    // Same structure, renamed field
}
```

**Migration script logic:**
```python
def migrate_v1_to_v2(v1_config: dict) -> dict:
    """Convert existing v1 prompt chains to v2 format."""
    v2_config = {
        "version": "2.0",
        "pipeline_id": extract_id_from_filename(v1_config.get('filename')),
        "model_defaults": {
            "provider": "bedrock",
            "model_id": "anthropic.claude-3-sonnet-20240229-v1:0"
        },
        "steps": [
            {
                "name": step['name'],
                "order": step['order'],
                "prompt_template": step['content'],
                "max_tokens": step.get('max_tokens', 4096),
                "validation": None,  # To be configured per-pipeline
                "output_transform": None
            }
            for step in v1_config.get('prompts_chain', [])
        ]
    }
    return v2_config
```

### 6.2 Migration Strategy (Gradual)

**Phase 1 (V1 of framework):**
- Framework runs alongside existing pipelines
- No automatic migration required
- Teams adopt framework voluntarily as they add new features

**Phase 2 (V2, optional):**
- Migration tool provided: `migrate_chain_to_framework.py`
- Teams migrate at their own pace
- Both v1 (direct Python) and v2 (framework) pipelines coexist

**Phase 3 (V3, optional, not in scope for v1):**
- Deprecate direct Python orchestration
- All pipelines must use framework
- Sunset date announced 6 months in advance

### 6.3 No Breaking Changes

- Existing `model_invoker.py` is **not modified**
- Existing validation patterns (jsonschema + CTK schemas) **unchanged**
- Existing Streamlit UI can call the framework as a backend layer
- Existing batch CSV processing logic **reused**

---

## 7. Open Questions and Design Decisions

### 7.1 Different Models/Temperature per Step

**Question:** How should the framework handle pipeline steps that need different models or temperature settings?

**Decision (v1):** 
- Add `model_override` field to each step config (as shown in Section 2.1)
- Override only applies to that step; global defaults used for all others
- Example: Step 0 uses Claude 3 Sonnet (fast analysis), Step 1 uses Claude 3 Opus (complex generation)

```json
{
  "name": "Generate Complex Items",
  "model_override": {
    "provider": "azure",
    "model_id": "gpt-4-turbo",
    "temperature": 0.9
  }
}
```

**Rationale:** Respects existing multi-provider layer, minimal new abstraction, easy to configure per-step.

---

### 7.2 Boundary Between Configuration and Code

**Question:** What is the right boundary between "configuration" and "code" for output transformation/normalization logic?

**Decision (v1):**
- **Config:** Prompt templates, model selection, validation schemas, step ordering, retry policies
- **Code:** Output transformations, custom validation, derived variable computation → **hook registry**

**Boundary rule:**
- If the logic is **deterministic, content-agnostic, and reusable** → config field (e.g., max_retries)
- If the logic is **stateful, algorithmic, or content-specific** → Python hook function (e.g., normalize assessment items)

**Example:**
- ✅ Config: `"max_tokens": 4000` (declarative parameter)
- ✅ Code hook: `"output_transform": "normalize_assessment_items"` (custom logic)
- ❌ Neither: Complex business logic like "pick best of 3 generations" → should be a dedicated step in the pipeline, not a hook

**Rationale:** Keeps config readable and maintainable; reserves code for logic that needs versioning/testing.

---

### 7.3 Dynamic Step Count

**Question:** How should the framework support content types where the number of steps isn't known until runtime?

**Decision (v1):**
- A step can declare it produces a loop variable via `dynamic_steps` config
- Subsequent steps can reference the loop variable in their templates
- Engine automatically handles looping of specified step ranges

**Example:**
```json
{
  "steps": [
    {
      "name": "Analyze Lesson",
      "order": 0,
      "prompt_template": "Analyze this lesson and determine how many video segments...",
      "output_transform": null
    },
    {
      "name": "Generate Video Questions",
      "order": 1,
      "prompt_template": "For video segment {video_index}, generate questions...",
      "output_transform": null
    }
  ],
  "dynamic_steps": [
    {
      "trigger_step": 0,
      "loop_over_key": "video_count",
      "loop_step_range": [1, 4],
      "loop_var_name": "video_index"
    }
  ]
}
```

**Behavior:**
1. Step 0 executes once, returns `{"video_count": 3, ...}`
2. Steps 1-4 execute 3 times each, with `{video_index}` = 0, 1, 2

**Rationale:** Declarative, no special control-flow syntax needed, scales to nested loops (future work).

---

### 7.4 Checkpoint Format: Human-Readable vs. Portable

**Question:** Should the checkpoint format be human-readable? Should it be portable across environments?

**Decision (v1):**
- **Readable:** Yes, JSON format with indentation for inspection/debugging
- **Portable:** Local filesystem only (not cloud storage)
- **Environment-specific:** Relative paths resolved from execution directory

**Example checkpoint:**
```json
{
  "pipeline_id": "reading-comprehension-grade-3-5",
  "run_id": "2026-05-31T14:30:00Z",
  "completed_row_ids": [1, 2, 3],
  "row_outputs": { ... }
}
```

**Rationale:** 
- JSON is debuggable; team can manually inspect and understand failures
- Single-machine first; cloud portability is a v2 feature
- No serialization of Python objects; everything is JSON-safe

**Future (v2):**
- Support S3/GCS checkpoint storage
- Support resumption across different machines
- Versioned checkpoint format with upgrade path

---

### 7.5 Failure Mode: Skip Row vs. Halt Batch

**Question:** When a row fails (max retries exceeded), should the batch halt or continue?

**Decision (v1):**
- Configurable per-pipeline via `batch_config.on_row_failure`
- Options: `"skip"` (continue), `"halt"` (stop batch), `"collect"` (log but continue, report at end)
- Default: `"collect"` (report errors but don't fail the batch)

```json
{
  "batch_config": {
    "on_row_failure": "collect",
    "max_row_errors_before_halt": 10
  }
}
```

**Rationale:** Batch jobs should be resilient; easier to fix 1 row than re-run 50.

---

## 8. Implementation Roadmap (not in scope of TDD, but informative)

### Phase 1 (V1 — Core Framework)
- [ ] Config schema (JSON + validation)
- [ ] PipelineRunner (execute steps, validate, retry)
- [ ] CheckpointManager (save/load progress)
- [ ] HookRegistry (register custom transformers)
- [ ] Migration script (v1.0 → v2.0 format)
- [ ] Documentation + examples
- [ ] Unit tests for retry logic, template resolution, checkpoint

### Phase 2 (V2 — Polish + Adoption)
- [ ] UI for monitoring batch progress
- [ ] Cloud checkpoint storage (S3/GCS)
- [ ] Nested dynamic loops
- [ ] Built-in hooks (common normalizations)
- [ ] Analytics/metrics collection

---

## 9. Success Criteria (from PRD)

| Criterion | How Addressed |
|-----------|---------------|
| New pipeline < 3 days | Config-first approach; no boilerplate code required |
| Content designers can modify templates | Prompts are JSON strings; no code changes |
| All pipelines get checkpoint/resume for free | Checkpoint logic in framework core |
| No quality degradation vs. current | Reuses existing model_invoker, validation, retry patterns |
| Non-goals respected (no visual builder, no parallel steps, no versioning) | Design focuses on declarative config, single-threaded execution, simple v1 checkpoint |

---

## 10. Assumptions

1. **Existing `model_invoker.py` will not be modified** — framework works with current API
2. **All pipelines are single-threaded within a row** — parallelism deferred to v2
3. **Input data is CSV/pandas DataFrame** — one row per content generation request
4. **Streamlit session state is ephemeral** — checkpoints saved to disk, not session
5. **JSON Schema validation is sufficient** — no need for custom validators beyond repair loop
6. **Developers are comfortable with Python** — hook registration requires Python code
7. **No real-time streaming** — outputs are generated and validated before passing to next step

---

## 11. Open Issues for Stakeholder Discussion

1. **Backwards Compatibility:** Do we require v1.0 chains to run on framework with zero changes, or is 1-2 field renames acceptable?
2. **Error Reporting:** For failed rows, should we auto-email summaries, or just log to console?
3. **Performance:** Are there SLAs for batch processing? (e.g., "50 rows in < 5 minutes")
4. **Access Control:** Should different teams have different hook registries, or one global registry?
5. **Observability:** Should we log every step invocation, or only errors?

---

## Appendix A: Configuration Checklist

Use this checklist to validate a new pipeline config before deployment:

- [ ] `pipeline_id` is unique and kebab-case
- [ ] `model_defaults.provider` is one of: bedrock, azure, gemini
- [ ] All `steps` have unique `order` values (0, 1, 2, ...)
- [ ] All referenced `schema_path` files exist and are valid JSON Schema
- [ ] All referenced `output_transform` hooks are registered in HookRegistry
- [ ] All `{placeholder}` names in prompts are either input columns, `{prompt_N_output}`, or `{segment_index}`
- [ ] `max_retries` is between 0 and 10
- [ ] `input_schema.required_columns` matches actual CSV columns provided

---

## Appendix B: Example: End-to-End Assessment Item Generation

**Input:** CSV with 1 row
```csv
lesson_code,about,LQ,LOs,vocab,standards,manuscript
AILIT-01-U1-L1,"AI basics","How do AI systems learn?","1. Explain patterns 2. Describe bias 3. Evaluate claims","artificial intelligence, model, bias","K12.AI.1, K12.AI.2","Full lesson manuscript here..."
```

**Config:** `assessments/ailit_item_prompt_chain.json` (v2.0)

**Execution flow:**
1. Load config and CSV
2. Validate config schema → ✅
3. Validate CSV columns match required → ✅
4. For row 1:
   a. Run "Content Analysis" step → outputs analysis JSON
   b. Run "Generate 29 MCQ Items" step, referencing `{prompt_0_output}` → outputs 29 items JSON
   c. Validate both outputs against schemas → ✅
   d. Apply `normalize_assessment_items` hook → corrects any formatting issues
   e. Save checkpoint
5. Export to: `output/ailit_item_generation_2026-05-31.json` + `.docx` + `.zip`
6. Report: "Processed 1 row, 0 errors"

---

## Appendix C: Glossary

| Term | Definition |
|------|-----------|
| **Pipeline** | A sequence of steps that process input rows into output content |
| **Step** | A single LLM invocation with prompt template, model config, and validation |
| **Checkpoint** | Serialized progress (completed rows, outputs) saved to disk for resumption |
| **Hook** | Custom Python function registered by name for output transformation or validation |
| **Template placeholder** | `{column_name}` or `{prompt_N_output}` substituted at runtime |
| **Repair loop** | Retry strategy: if output invalid, append error to prompt and retry |
| **Dynamic steps** | Steps whose count is determined at runtime by a prior step's output |
| **Model override** | Per-step configuration to use a different model/provider/temperature |

---

**Document version:** 1.0  
**Last updated:** May 31, 2026  
**Status:** Draft — Ready for stakeholder review
