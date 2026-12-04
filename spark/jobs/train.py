"""Point d'entrée minimal de l'entraînement ML."""

import argparse


def main() -> None:
    parser = argparse.ArgumentParser(description="Entraînement ML AgriData")
    parser.parse_args()


if __name__ == "__main__":
    main()
