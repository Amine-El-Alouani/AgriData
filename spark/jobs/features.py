"""Point d'entrée minimal de la préparation des variables ML."""

import argparse


def main() -> None:
    parser = argparse.ArgumentParser(description="Préparation des variables ML AgriData")
    parser.parse_args()


if __name__ == "__main__":
    main()
