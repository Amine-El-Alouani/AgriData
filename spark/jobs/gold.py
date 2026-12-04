"""Point d'entrée minimal du job Gold."""

import argparse


def main() -> None:
    parser = argparse.ArgumentParser(description="Job Spark Gold")
    parser.parse_args()


if __name__ == "__main__":
    main()
