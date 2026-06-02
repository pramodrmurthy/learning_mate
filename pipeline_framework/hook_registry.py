"""
Hook registry for registering and retrieving custom pipeline hooks.
Allows developers to inject custom logic without modifying the framework.
"""

from typing import Callable, Dict, Any
import json


class HookRegistry:
    """Registry for custom pipeline hooks (output transformers, validators, etc.)."""

    _hooks: Dict[str, Callable] = {}

    @staticmethod
    def register(hook_name: str, hook_func: Callable) -> None:
        """Register a custom hook function.

        Args:
            hook_name: Unique name for the hook (referenced in config)
            hook_func: Callable that implements the hook logic
        """
        if not isinstance(hook_name, str) or not hook_name.strip():
            raise ValueError("hook_name must be a non-empty string")
        if not callable(hook_func):
            raise ValueError(f"hook_func must be callable, got {type(hook_func)}")

        HookRegistry._hooks[hook_name] = hook_func
        print(f"✓ Registered hook: {hook_name}")

    @staticmethod
    def get(hook_name: str) -> Callable:
        """Retrieve a registered hook by name.

        Args:
            hook_name: Name of the hook to retrieve

        Returns:
            The hook function

        Raises:
            ValueError: If hook is not registered
        """
        if hook_name not in HookRegistry._hooks:
            registered = list(HookRegistry._hooks.keys())
            raise ValueError(
                f"Unknown hook: '{hook_name}'. Registered hooks: {registered}"
            )
        return HookRegistry._hooks[hook_name]

    @staticmethod
    def exists(hook_name: str) -> bool:
        """Check if a hook is registered."""
        return hook_name in HookRegistry._hooks

    @staticmethod
    def list_hooks() -> Dict[str, Callable]:
        """Return all registered hooks."""
        return HookRegistry._hooks.copy()

    @staticmethod
    def clear() -> None:
        """Clear all registered hooks (for testing)."""
        HookRegistry._hooks.clear()


# Built-in hooks (reusable transformations)

def normalize_json_output(output: str, row_data: Dict[str, Any], prior_outputs: Dict[str, str]) -> str:
    """Ensure output is valid JSON."""
    try:
        # Try to parse as JSON
        parsed = json.loads(output)
        # Re-serialize with consistent formatting
        return json.dumps(parsed, indent=2)
    except json.JSONDecodeError:
        raise ValueError(f"Output is not valid JSON: {output[:100]}...")


def passthrough(output: str, row_data: Dict[str, Any], prior_outputs: Dict[str, str]) -> str:
    """No transformation; return output as-is."""
    return output


def extract_json_block(output: str, row_data: Dict[str, Any], prior_outputs: Dict[str, str]) -> str:
    """Extract JSON from markdown code block (```json ... ```)."""
    if "```json" in output and "```" in output[output.index("```json") + 7:]:
        start = output.index("```json") + 7
        end = output.index("```", start)
        json_str = output[start:end].strip()
        # Validate it's valid JSON
        json.loads(json_str)
        return json_str
    # If no code block, assume it's raw JSON
    return output


def lowercase_keys(output: str, row_data: Dict[str, Any], prior_outputs: Dict[str, str]) -> str:
    """Convert all JSON object keys to lowercase."""
    data = json.loads(output)

    def lowercase_dict_keys(obj):
        if isinstance(obj, dict):
            return {k.lower(): lowercase_dict_keys(v) for k, v in obj.items()}
        elif isinstance(obj, list):
            return [lowercase_dict_keys(item) for item in obj]
        return obj

    lowercased = lowercase_dict_keys(data)
    return json.dumps(lowercased, indent=2)


# Register built-in hooks
HookRegistry.register("normalize_json_output", normalize_json_output)
HookRegistry.register("passthrough", passthrough)
HookRegistry.register("extract_json_block", extract_json_block)
HookRegistry.register("lowercase_keys", lowercase_keys)
