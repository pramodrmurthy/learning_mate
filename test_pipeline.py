"""
Simple test suite for Pipeline Framework.
Shows how the framework works and where LLM connects.
"""

import json
import tempfile
from pathlib import Path
from pipeline_framework import load_config, PipelineRunner, CheckpointManager


def test_config_loading():
    """Test 1: Can we load and validate a config?"""
    print("\nTest 1: Loading configuration...")

    # Create a minimal valid config
    config_data = {
        "version": "2.0",
        "pipeline_id": "test-pipeline",
        "pipeline_name": "Test Pipeline",
        "model_defaults": {
            "provider": "bedrock",
            "model_id": "claude-3-sonnet"
        },
        "steps": [
            {
                "name": "Step 1",
                "order": 0,
                "prompt_template": "Analyze: {input_text}"
            }
        ],
        "input_schema": {
            "required_columns": ["id", "input_text"]
        }
    }

    # Write to temp file
    with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
        json.dump(config_data, f)
        config_file = f.name

    try:
        config = load_config(config_file)
        assert config.pipeline_id == "test-pipeline"
        print("  PASS: Config loaded successfully")
        return True
    except Exception as e:
        print(f"  FAIL: {e}")
        return False
    finally:
        Path(config_file).unlink()


def test_with_mock_llm():
    """Test 2: Can we run a pipeline with a mock LLM?"""
    print("\nTest 2: Running pipeline with mock LLM...")

    # Create config
    config_data = {
        "version": "2.0",
        "pipeline_id": "test-mock",
        "pipeline_name": "Test with Mock",
        "model_defaults": {
            "provider": "bedrock",
            "model_id": "claude-3-sonnet"
        },
        "steps": [
            {
                "name": "Analyze",
                "order": 0,
                "prompt_template": "Analyze: {input_text}"
            }
        ],
        "input_schema": {
            "required_columns": ["id", "input_text"]
        }
    }

    with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
        json.dump(config_data, f)
        config_file = f.name

    try:
        # Load config
        config = load_config(config_file)

        # Create mock LLM function
        def mock_llm(model_config, prompt, **kwargs):
            """This is where a REAL LLM would be called."""
            # In production, you would call:
            # - OpenAI API: openai.ChatCompletion.create()
            # - Anthropic API: anthropic.Anthropic().messages.create()
            # - AWS Bedrock: boto3 client
            # For now, just return mock data
            return json.dumps({
                "analysis": f"Mock analysis of: {prompt[:30]}...",
                "sentiment": "positive"
            })

        # Create checkpoint manager
        checkpoint_mgr = CheckpointManager()

        # Create runner with mock LLM
        runner = PipelineRunner(config, model_invoker_fn=mock_llm, checkpoint_mgr=checkpoint_mgr)

        # Sample data
        rows = [
            {"id": 1, "input_text": "This is great"},
            {"id": 2, "input_text": "This is okay"}
        ]

        # Run pipeline
        result = runner.run_batch(rows, run_id="test-mock-run")

        assert result.completed_rows == 2
        print("  PASS: Pipeline executed with mock LLM")
        return True

    except Exception as e:
        print(f"  FAIL: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        Path(config_file).unlink()


def test_with_real_llm_example():
    """Test 3: Example of how to connect a REAL LLM."""
    print("\nTest 3: How to connect a real LLM (example code)...")

    # Example: How you would implement a real LLM connection
    example_code = """
    # Option 1: Using Anthropic SDK (Claude)
    from anthropic import Anthropic

    def invoke_anthropic(model_config, prompt, **kwargs):
        client = Anthropic(api_key="your-api-key")
        message = client.messages.create(
            model=model_config["model_id"],
            max_tokens=kwargs.get("max_tokens", 1024),
            messages=[{"role": "user", "content": prompt}]
        )
        return message.content[0].text

    # Option 2: Using OpenAI SDK
    from openai import OpenAI

    def invoke_openai(model_config, prompt, **kwargs):
        client = OpenAI(api_key="your-api-key")
        response = client.chat.completions.create(
            model=model_config["model_id"],
            max_tokens=kwargs.get("max_tokens", 1024),
            messages=[{"role": "user", "content": prompt}]
        )
        return response.choices[0].message.content

    # Option 3: Using AWS Bedrock
    import boto3

    def invoke_bedrock(model_config, prompt, **kwargs):
        client = boto3.client("bedrock-runtime")
        response = client.invoke_model(
            modelId=model_config["model_id"],
            body=json.dumps({
                "prompt": prompt,
                "max_tokens": kwargs.get("max_tokens", 1024)
            })
        )
        return json.loads(response["body"].read())["response"]

    # Then use it like this:
    runner = PipelineRunner(config, model_invoker_fn=invoke_anthropic)
    result = runner.run_batch(rows)
    """

    print("  Example code for connecting real LLMs:")
    print(example_code)
    print("  INFO: For testing, use mock LLM. For production, use real LLM.")
    return True


def run_all_tests():
    """Run all tests."""
    print("="*60)
    print("PIPELINE FRAMEWORK TEST SUITE")
    print("="*60)

    tests = [
        test_config_loading,
        test_with_mock_llm,
        test_with_real_llm_example
    ]

    results = []
    for test in tests:
        try:
            results.append(test())
        except Exception as e:
            print(f"Test error: {e}")
            results.append(False)

    print("\n" + "="*60)
    print(f"Results: {sum(results)}/{len(results)} tests passed")
    print("="*60)

    return all(results)


if __name__ == "__main__":
    success = run_all_tests()
    exit(0 if success else 1)
