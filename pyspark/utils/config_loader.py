"""YAML config loader with environment override merging.

Loads base.yaml and merges with the environment-specific YAML file
(dev.yaml, sit.yaml, uat.yaml, prod.yaml). Supports environment variable
substitution for secrets using the ``${VAR_NAME}`` pattern.
"""

import os
import re
from pathlib import Path
from typing import Any, Dict

import yaml


def _resolve_env_vars(value: str) -> str:
    """Replace ``${VAR_NAME}`` tokens with environment variable values."""
    pattern = re.compile(r"\$\{([^}]+)\}")
    def _replacer(match: re.Match[str]) -> str:
        var_name = match.group(1)
        return os.environ.get(var_name, match.group(0))
    return pattern.sub(_replacer, value)


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """Recursively merge *override* into *base*, returning a new dict."""
    merged: Dict[str, Any] = dict(base)
    for key, value in override.items():
        if key in merged and isinstance(merged[key], dict) and isinstance(value, dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged


def _resolve_all(obj: Any) -> Any:
    """Walk the config tree and resolve env vars in all string values."""
    if isinstance(obj, str):
        return _resolve_env_vars(obj)
    if isinstance(obj, dict):
        return {k: _resolve_all(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_resolve_all(item) for item in obj]
    return obj


def load_config(environment: str, config_dir: str | None = None) -> Dict[str, Any]:
    """Load and merge configuration for the given *environment*.

    Parameters
    ----------
    environment:
        One of ``dev``, ``sit``, ``uat``, ``prod``.
    config_dir:
        Path to the ``config/`` directory. Defaults to the ``config/``
        directory adjacent to this source file.

    Returns
    -------
    dict
        Fully merged and env-var-resolved configuration dictionary.
    """
    if config_dir is None:
        config_dir = str(Path(__file__).resolve().parent.parent / "config")

    base_path = os.path.join(config_dir, "base.yaml")
    env_path = os.path.join(config_dir, f"{environment}.yaml")

    with open(base_path, "r") as fh:
        base_cfg: Dict[str, Any] = yaml.safe_load(fh) or {}

    env_cfg: Dict[str, Any] = {}
    if os.path.exists(env_path):
        with open(env_path, "r") as fh:
            env_cfg = yaml.safe_load(fh) or {}

    merged = _deep_merge(base_cfg, env_cfg)
    resolved: Dict[str, Any] = _resolve_all(merged)  # type: ignore[assignment]
    return resolved
