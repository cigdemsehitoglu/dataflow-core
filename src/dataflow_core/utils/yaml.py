"""Strict YAML loading helpers for configuration files."""

from __future__ import annotations

import yaml
from yaml.constructor import ConstructorError
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode


def _check_unique_keys(node: Node, visited: set[int]) -> None:
    """Recursively reject duplicate scalar keys in YAML mappings."""

    node_id = id(node)
    if node_id in visited:
        return
    visited.add(node_id)

    if isinstance(node, MappingNode):
        seen: set[tuple[str, str]] = set()
        for key_node, value_node in node.value:
            if isinstance(key_node, ScalarNode):
                fingerprint = (key_node.tag, key_node.value)
                if fingerprint in seen:
                    key = key_node.value
                    raise ConstructorError(
                        "while checking a configuration mapping",
                        node.start_mark,
                        f"found duplicate key {key!r}",
                        key_node.start_mark,
                    )
                seen.add(fingerprint)
            _check_unique_keys(key_node, visited)
            _check_unique_keys(value_node, visited)
    elif isinstance(node, SequenceNode):
        for item in node.value:
            _check_unique_keys(item, visited)


def safe_load_unique(stream: str) -> object:
    """Safely load YAML while rejecting repeated scalar mapping keys.

    The normal SafeLoader remains responsible for constructing Python values;
    this preflight only prevents silent last-value-wins behavior for duplicate
    configuration keys.
    """

    root = yaml.compose(stream, Loader=yaml.SafeLoader)
    if root is not None:
        _check_unique_keys(root, set())
    return yaml.safe_load(stream)
