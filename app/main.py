"""Entrypoint for running services locally.

This module provides a small CLI to run either the producer or consumer
for local development. Production deployment is expected to use Docker.
"""
from __future__ import annotations

import argparse
import signal
import sys
from app.utils.logger import get_logger
from app.config import get_settings


logger = get_logger("main")
settings = get_settings()


def _signal_handler(signum, frame):
    logger.info("Received shutdown signal, exiting...")
    sys.exit(0)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--role", choices=["producer", "consumer"], required=True)
    args = parser.parse_args()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    logger.info("Starting service", extra={"service": settings.SERVICE_NAME, "role": args.role})

    if args.role == "producer":
        from app.producer import generator

        generator.run()
    else:
        from app.consumer import consumer as consumer_mod

        consumer_mod.run()


if __name__ == "__main__":
    main()
