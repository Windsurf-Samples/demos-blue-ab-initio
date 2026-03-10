"""Configuration loader – merges base.yaml with environment-specific overrides."""

import os
from copy import deepcopy
from typing import Any, Dict

import yaml


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """Recursively merge *override* into *base* (mutates *base*)."""
    for key, value in override.items():
        if key in base and isinstance(base[key], dict) and isinstance(value, dict):
            _deep_merge(base[key], value)
        else:
            base[key] = value
    return base


def load_config(env: str = "dev", config_dir: str | None = None) -> Dict[str, Any]:
    """Load configuration by merging ``base.yaml`` with ``<env>.yaml``.

    Parameters
    ----------
    env:
        Environment name (e.g. ``dev``, ``sit``, ``uat``, ``prod``).
    config_dir:
        Optional path to the directory containing YAML config files.
        Defaults to ``<project_root>/config``.

    Returns
    -------
    dict
        Merged configuration dictionary with sections:
        ``paths``, ``thresholds``, ``database``, ``processing``.
    """
    if config_dir is None:
        config_dir = os.path.join(os.path.dirname(os.path.dirname(__file__)), "config")

    base_path = os.path.join(config_dir, "base.yaml")
    env_path = os.path.join(config_dir, f"{env}.yaml")

    with open(base_path, "r") as fh:
        base_cfg: Dict[str, Any] = yaml.safe_load(fh) or {}

    config = deepcopy(base_cfg)

    if os.path.exists(env_path):
        with open(env_path, "r") as fh:
            env_cfg: Dict[str, Any] = yaml.safe_load(fh) or {}
        _deep_merge(config, env_cfg)

    return config
