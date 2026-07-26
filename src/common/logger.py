"""Centralized logging module for the Financial Market Lakehouse.

Provides a factory function to get logger instances with standardized formatting
and log levels configurable via environment variables. Avoids duplicate log handlers.
"""

import logging
import sys
from typing import Optional
from src.common.config import settings


def get_logger(name: Optional[str] = None) -> logging.Logger:
    """Return a configured logger instance.

    Args:
        name: Name of the logger, typically __name__ of the calling module.

    Returns:
        logging.Logger: Fully configured logger instance.
    """
    logger_name = name or settings.PIPELINE_NAME
    logger = logging.getLogger(logger_name)

    # Avoid adding duplicate handlers if logger is already configured
    if logger.handlers:
        return logger

    log_level = getattr(logging, settings.LOG_LEVEL, logging.INFO)
    logger.setLevel(log_level)

    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(log_level)

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)

    # Prevent propagation to parent loggers to prevent duplicate output
    logger.propagate = False

    return logger
