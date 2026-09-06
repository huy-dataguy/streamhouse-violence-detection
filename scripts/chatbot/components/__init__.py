"""Lazy exports: importing pure components must not start/configure the LLM stack."""
from importlib import import_module

__version__ = "2.0.0"
_EXPORTS = {'TrinoClient': 'trino_client', 'DataLayer': 'trino_client', 'SQLGenerator': 'sql_generator', 'EvidenceService': 'evidence_service'}
__all__ = list(_EXPORTS)


def __getattr__(name):
    if name not in _EXPORTS:
        raise AttributeError(name)
    value = getattr(import_module('.' + _EXPORTS[name], __name__), name)
    globals()[name] = value
    return value
