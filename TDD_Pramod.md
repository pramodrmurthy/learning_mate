# Technical Design Document: Declarative Content Generation Pipeline Framework

## The Complete Picture

We're building a framework that lets teams define content generation pipelines using JSON files instead of writing 800-1500 lines of boilerplate code each time. This cuts development time from 2-3 weeks down to 3-5 days.

The core idea is simple: separate what you want to do (configuration) from how to do it (the engine). Content teams write JSON, our framework handles the execution.

---

## 1. How It All Works Together

### The 3 Layers

**Top Layer - Config (JSON files)**
- Content teams define pipelines here
- No Python code needed
- Easy to understand and modify

**Middle Layer - Engine (Python)**
- Reads the config
- Executes steps in order
- Handles retries, validation, checkpointing
- This is where the work happens

**Bottom Layer - Integration (Existing code)**
- Uses the existing model invocation system
- Works with Azure, AWS, Google
- Uses existing validation schemas
- No need to reinvent the wheel

### What Actually Happens

For each row of input data:

1. Read the config file
2. For each step (in order):
   - Replace placeholders in the prompt (like `{lesson_code}`)
   - Call the LLM
   - Check if the output is valid
   - If not valid, retry with error feedback
   - If valid, save the output for the next step
3. Save progress (checkpoint)
4. Move to next row

If something fails, the checkpoint lets you resume where you left off instead of restarting.

---

## 2. How to Define a Pipeline (Configuration)

Pipelines are JSON files that look like this:

```json
{
  "version": "2.0",
  "pipeline_id": "my-pipeline",
  "pipeline_name": "My Pipeline",
  
  "model_defaults": {
    "provider": "bedrock",
    "model_id": "claude-3-sonnet",
    "temperature": 0.7
  },
  
  "steps": [
    {
      "name": "Step 1",
      "order": 0,
      "prompt_template": "Do something with {input_data}",
      "validation": {
        "schema_path": "schemas/step1.json"
      }
    },
    {
      "name": "Step 2",
      "order": 1,
      "prompt_template": "Now use {prompt_0_output}",
      "output_transform": "clean_up_output"
    }
  ],
  
  "input_schema": {
    "required_columns": ["id", "input_data"]
  }
}
```

Key points:

- `steps` must be numbered 0, 1, 2, etc. (order matters)
- `{prompt_0_output}` refers to the output from step 0
- `{input_data}` refers to a column in your input CSV
- Each step can have a validation schema to check the LLM's output
- Steps can call different LLMs if needed

---

## 3. The Execution Engine

### What Does It Do?

The execution engine is like a conductor orchestrating an orchestra:

1. Loads the config and validates it
2. Reads the input CSV
3. For each row, runs it through all steps
4. Handles errors and retries
5. Saves progress so it can resume if interrupted

### Step Execution in Detail

For each step:

1. **Replace placeholders**
   - `{column_name}` → value from the input row
   - `{prompt_0_output}` → output from step 0
   - If placeholders aren't replaced, error out immediately

2. **Call the LLM**
   - Use the model specified (or override for this step)
   - Get the response

3. **Validate the response**
   - Check it against a JSON schema
   - If invalid: retry up to N times
   - Each retry appends the error to the prompt

4. **Transform the output (optional)**
   - Run custom Python code on the response
   - Normalize the format, fix common mistakes, etc.

5. **Pass to next step**
   - Store the output so step 1 can use it as `{prompt_0_output}`

### Retry Logic

If a step fails validation:

- Append the error to the original prompt
- Ask the LLM to fix it
- Repeat up to N times
- If still failing after N attempts, skip this row and log the error

This handles cases where the LLM makes small formatting mistakes.

---

## 4. Making It Extensible (Hooks)

Sometimes you need custom logic that isn't covered by basic config. We handle that with "hooks". 

### Output Transformation Hook

```python
def clean_up_assessment_items(output, row_data, prior_outputs):
    items = json.loads(output)
    # Fix common mistakes
    if len(items) != 29:
        items = items[:29]
    return json.dumps(items)

HookRegistry.register("clean_up_assessment_items", clean_up_assessment_items)
```

Then in config:

```json
{
  "output_transform": "clean_up_assessment_items"
}
```

### Pre-Step Hook

Add computed variables before running a step:

```python
def inject_grade_level(row_data, prior_outputs):
    grade = row_data.get("grade_level")
    return {"grade_context": f"Grade {grade} level", **row_data}
```

### Why This Pattern?

- Developers write Python (what they're good at)
- Content teams write JSON (what they understand)
- Framework doesn't need to know about custom logic
- Easy to test and maintain

---

## 5. Resuming After Interruption (Checkpointing)

### The Problem

Batch jobs take a long time. If they fail halfway through, you lose all progress.

### Our Solution

After each row completes, we save a checkpoint file:

```json
{
  "pipeline_id": "my-pipeline",
  "run_id": "2026-05-31T14:30:00Z",
  "completed_row_ids": [1, 2, 3],
  "row_outputs": {
    "1": {
      "Step 1": "{...}",
      "Step 2": "{...}"
    }
  }
}
```

If the job is interrupted and you restart:

1. Load the checkpoint
2. Skip rows 1, 2, 3 (already done)
3. Continue with row 4

This means you never lose progress.

---

## 6. Migrating Existing Pipelines

The good news: existing pipeline configs are already mostly compatible.

Old format:
```json
{
  "version": "1.0",
  "prompts_chain": [...]
}
```

New format:
```json
{
  "version": "2.0",
  "steps": [...]
}
```

---

## 8. How to Build It

### Core Files

- `pipeline_config.py` - Load and validate configs
- `pipeline_runner.py` - Execute the pipeline
- `checkpoint_manager.py` - Save/load progress
- `hook_registry.py` - Register custom functions

### Integration

Fits into existing systems:

- Reuses `model_invoker.py` (no changes needed)
- Works with existing schemas
- Works with existing CSV/spreadsheet input
- Adds a new abstraction layer on top
---

## 9. Success Looks Like This

- New pipeline takes 3-5 days instead of 2-3 weeks
- Content teams can modify prompts without code changes
- All pipelines get checkpoint/resume for free
- Quality and speed stay the same as before
- Developers spend less time on boilerplate

---

## 10. Questions We Need Answers To

These are open questions for the team:

1. Should different steps be able to use different models? (Yes → design with model_override)
2. What's the boundary between config and code? (Config = declarative, Code = custom logic)
3. How do we handle runtime-determined step counts? (Dynamic steps config)
4. Should checkpoints be human-readable? (Yes → JSON files)
5. When a batch fails, should we skip that row or halt everything? (Config option: skip/halt/collect)

---

## Summary

The framework works like this:

1. Content teams write pipeline configs in JSON
2. Framework loads and validates the config
3. For each row, framework runs it through all steps
4. If something fails, retries with error feedback
5. Saves progress after each row
6. Can resume from where it stopped

Simple, reliable, extensible.

That's the design.
