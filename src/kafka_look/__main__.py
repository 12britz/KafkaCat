"""CLI entry point for kafka-look."""

import sys

from kafka_look.app import main


def cli():
    sys.exit(main())


if __name__ == "__main__":
    cli()
