"""Reproducible random sample of N reviews from the JSON-lines file."""
import argparse
import os
import random


def count_lines(path):
    n = 0
    with open(path, "rb") as f:
        for _ in f:
            n += 1
    return n


def make_sample(input_path, output_path, n, seed):
    total = count_lines(input_path)
    if n > total:
        raise ValueError(f"n={n} is larger than the number of lines ({total})")
    chosen = set(random.Random(seed).sample(range(total), n))
    tmp = output_path + ".tmp"
    written = 0
    with open(input_path, "rb") as src, open(tmp, "wb") as dst:
        for i, line in enumerate(src):
            if i in chosen:
                dst.write(line)
                written += 1
    os.replace(tmp, output_path)
    return total, written


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", required=True)
    p.add_argument("--n", type=int, required=True)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--output", required=True)
    a = p.parse_args()
    inp = os.path.expanduser(a.input)
    out = os.path.expanduser(a.output)
    total, written = make_sample(inp, out, a.n, a.seed)
    print(f"read {total} lines, wrote {written} to {out} (seed={a.seed})")


if __name__ == "__main__":
    main()
