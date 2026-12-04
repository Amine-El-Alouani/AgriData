"""Point d'entrée minimal du job de streaming Bronze."""

import argparse


def main() -> None:
    parser = argparse.ArgumentParser(description="Job Spark Structured Streaming Bronze")
    parser.parse_args()


if __name__ == "__main__":
    main()
