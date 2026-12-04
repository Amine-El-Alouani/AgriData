"""Point d'entrée minimal du job Silver."""

import argparse


def main() -> None:
    parser = argparse.ArgumentParser(description="Job Spark Silver")
    parser.parse_args()


if __name__ == "__main__":
    main()
