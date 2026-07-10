"""Logging configuration for the pubsub-mcp application.

Sets up standard Python logging with GCP Cloud Logging integration
when running outside a local environment.
"""

import logging
import os

import google.cloud.logging


def setup_logging() -> None:
    """Configure application-wide logging.

    Initialises standard Python logging with a consistent format, then
    attaches Google Cloud Logging unless the ``ENV`` environment variable
    is set to ``local``.
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    if os.getenv("ENV") == "local":
        logging.info("Running locally. GCP logging is disabled.")
        return

    try:
        client = google.cloud.logging.Client()
        client.setup_logging()
    except Exception as e:
        logging.warning(
            "Failed to initialise GCP logging: %s. Using local logging.",
            e,
        )
