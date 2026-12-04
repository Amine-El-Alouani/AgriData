"""Point d'entrée minimal du DAG quotidien AgriData."""

import argparse


def main() -> None:
    parser = argparse.ArgumentParser(description="Orchestration quotidienne AgriData")
    parser.parse_args()


if __name__ == "__main__":
    main()
