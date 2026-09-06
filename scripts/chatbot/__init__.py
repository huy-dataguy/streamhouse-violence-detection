"""Lazy exports: importing pure components must not start/configure the LLM stack."""
from importlib import import_module

__version__ = "2.0.0"
_EXPORTS = {'settings': 'config', 'validate_config': 'config', 'setup_logger': 'logger', 'create_agent_graph': 'agent', 'AgentState': 'agent'}
__all__ = list(_EXPORTS)


def __getattr__(name):
    if name not in _EXPORTS:
        raise AttributeError(name)
    value = getattr(import_module('.' + _EXPORTS[name], __name__), name)
    globals()[name] = value
    return value
