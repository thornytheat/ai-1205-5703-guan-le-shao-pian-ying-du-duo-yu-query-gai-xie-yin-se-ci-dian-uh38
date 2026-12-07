"""Facade module alias for the multilingual batch inquiry receipt subsystem.

Canonical implementation: :mod:`musical_reed_query.reed_batch_receipt`;
primary facade: :mod:`musical_reed_query.batch_receipt`.
"""

from .batch_receipt import *  # noqa: F401,F403
from .batch_receipt import __all__ as _ALL

__all__ = list(_ALL)
