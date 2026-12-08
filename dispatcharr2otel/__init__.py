"""OpenTelemetry plugin for Dispatcharr."""

# Define this before Plugin imports any modules that may read the schema version.
__version__ = "0.1.0"  # x-release-please-version

from .plugin import Plugin

__all__ = ["Plugin", "__version__"]
