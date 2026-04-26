import logging
import json
from datetime import datetime, timezone


class JsonFormatter(logging.Formatter):
    """Formateur de logs structurés au format JSON."""

    def format(self, record):
        log_entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if hasattr(record, "custom_fields"):
            log_entry.update(record.custom_fields)
        return json.dumps(log_entry, default=str)


class StructuredLogger:
    """Logger structuré avec sortie JSON pour le monitoring."""

    def __init__(self, name):
        self.logger = logging.getLogger(name)
        self.logger.setLevel(logging.INFO)
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(JsonFormatter())
            self.logger.addHandler(handler)

    def info(self, message, **kwargs):
        self.logger.info(message, extra={"custom_fields": kwargs})

    def error(self, message, **kwargs):
        self.logger.error(message, extra={"custom_fields": kwargs})

    def warning(self, message, **kwargs):
        self.logger.warning(message, extra={"custom_fields": kwargs})

    def debug(self, message, **kwargs):
        self.logger.debug(message, extra={"custom_fields": kwargs})
