"""Sequential baseline: read -> score -> aggregate the reviews on one core."""
import argparse


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", required=True, help="JSON-lines review file")
    p.add_argument("--n-reviews", type=int, default=None, help="use only the first N reviews (default: all)")
    p.add_argument("--workers", type=int, default=1, help="always 1 for the sequential version")
    p.add_argument("--output", default="results/tables/sequential.csv", help="where to write the output table")
    args = p.parse_args()

    if args.workers != 1:
        p.error("the sequential baseline always uses 1 worker")

    print(args)


if __name__ == "__main__":
    main()