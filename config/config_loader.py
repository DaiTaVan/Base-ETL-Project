"""
Config management - load từ YAML hoặc environment variables.
"""

import os
import json
from pathlib import Path
from typing import Any, Dict, Optional


def load_config(config_path: str) -> Dict[str, Any]:
    """Load config từ YAML file."""
    try:
        import yaml
    except ImportError:
        raise ImportError("PyYAML chưa được cài. Chạy: pip install pyyaml")

    with open(config_path) as f:
        config = yaml.safe_load(f)

    # Resolve env vars: ${VAR_NAME} hoặc ${VAR_NAME:default}
    return _resolve_env(config)


def _resolve_env(obj: Any) -> Any:
    """Đệ quy thay thế ${ENV_VAR} trong config."""
    if isinstance(obj, str):
        import re
        def replace(match):
            parts = match.group(1).split(":", 1)
            var_name = parts[0]
            default = parts[1] if len(parts) > 1 else None
            value = os.environ.get(var_name, default)
            if value is None:
                raise EnvironmentError(f"Environment variable '{var_name}' không được set")
            return value
        return re.sub(r"\$\{([^}]+)\}", replace, obj)
    elif isinstance(obj, dict):
        return {k: _resolve_env(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [_resolve_env(item) for item in obj]
    return obj


def get_env(key: str, default: Optional[str] = None, required: bool = False) -> Optional[str]:
    """Lấy giá trị env var."""
    value = os.environ.get(key, default)
    if required and value is None:
        raise EnvironmentError(f"Required environment variable '{key}' không được set")
    return value
