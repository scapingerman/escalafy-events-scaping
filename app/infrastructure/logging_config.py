"""Structured JSON logging configuration.

Every log line emitted anywhere in the system goes through this configuration.
Output is one JSON object per line on stdout, suitable for log aggregators
(Datadog, ELK, CloudWatch, Loki, etc.) without further parsing.

Required fields per the project spec: timestamp, level, message, component.
"""

from __future__ import annotations

import logging
import sys
from typing import Final

from pythonjsonlogger.jsonlogger import JsonFormatter

_LOG_FORMAT: Final[str] = "%(timestamp)s %(level)s %(name)s %(message)s"


class _ContextualJsonFormatter(JsonFormatter):
    """JSON formatter that normalizes the required fields.

    The base ``JsonFormatter`` emits ``asctime`` and ``levelname``; we rename
    them to ``timestamp`` and ``level`` to match the project's logging spec,
    and ensure every record carries the ``component`` field that names the
    emitter (e.g. "api", "consumer", "aggregator").
    """

    def add_fields(
        self,
        log_record: dict[str, object],
        record: logging.LogRecord,
        message_dict: dict[str, object],
    ) -> None:
        super().add_fields(log_record, record, message_dict)
        log_record["timestamp"] = self.formatTime(record, datefmt="%Y-%m-%dT%H:%M:%S%z")
        log_record["level"] = record.levelname
        log_record["component"] = record.name
        # Drop redundant fields to keep lines compact.
        log_record.pop("name", None)
        log_record.pop("levelname", None)
        log_record.pop("asctime", None)


def configure_logging(level: str = "INFO") -> None:
    """Install the JSON formatter on the root logger.

    Call this once at process startup, before any other code logs anything.
    Idempotent: calling twice replaces handlers cleanly.

    Args:
        level: Minimum log level to emit. One of DEBUG, INFO, WARNING, ERROR.
    """
    handler = logging.StreamHandler(stream=sys.stdout)
    handler.setFormatter(_ContextualJsonFormatter(_LOG_FORMAT))

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level.upper())


def get_logger(component: str) -> logging.Logger:
    """Return a logger bound to a component name.

    The component name appears in every log line as ``component`` and is the
    primary axis for filtering logs in aggregators.

    Args:
        component: Short identifier for the emitter, e.g. "api", "consumer",
            "aggregator", "identity".
    """
    return logging.getLogger(component)