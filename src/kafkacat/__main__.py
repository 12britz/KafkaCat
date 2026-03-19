"""CLI entry point for Kafkacat."""

import sys

from kafkacat.app import main


def cli():
    sys.exit(main())


if __name__ == "__main__":
    cli()
