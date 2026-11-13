"""Synthetic review generator: fallback if the Yelp data cannot be used.

Same schema as the real file (one JSON object per line), built from sentence
templates. The star rating controls how many positive or negative sentences
a review gets, so VADER scores follow the stars roughly like real data.
"""
import argparse
import json
import os
import random
from datetime import date, timedelta

POS = [
    "The food was great.", "Absolutely loved the service.",
    "Friendly staff and a lovely atmosphere.", "Best meal I have had in months.",
    "Highly recommend this place.", "Everything was delicious.",
]
NEG = [
    "The food was terrible.", "Awful service and rude staff.",
    "Cold food and a dirty table.", "Worst experience ever.",
    "I will never come back.", "Everything was disappointing.",
]
NEU = [
    "We went there on Tuesday.", "The menu has about thirty items.",
    "It is located near the station.", "We ordered two dishes.",
    "The place opens at noon.",
]
START = date(2015, 1, 1)
DAYS = (date(2022, 1, 1) - START).days


def make_review(rng, n_businesses):
    stars = rng.randint(1, 5)
    p_pos = (stars - 1) / 4
    sentences = []
    for _ in range(rng.randint(2, 6)):
        if rng.random() < 0.3:
            sentences.append(rng.choice(NEU))
        elif rng.random() < p_pos:
            sentences.append(rng.choice(POS))
        else:
            sentences.append(rng.choice(NEG))
    day = START + timedelta(days=rng.randrange(DAYS))
    return {
        "review_id": f"{rng.getrandbits(64):016x}",
        "user_id": f"u{rng.randrange(10 * n_businesses):07d}",
        "business_id": f"biz{rng.randrange(n_businesses):05d}",
        "stars": float(stars), "useful": 0, "funny": 0, "cool": 0,
        "text": " ".join(sentences),
        "date": f"{day.isoformat()} {rng.randrange(24):02d}:00:00",
    }


def generate(output_path, n, seed, n_businesses):
    rng = random.Random(seed)
    with open(output_path, "w") as f:
        for _ in range(n):
            f.write(json.dumps(make_review(rng, n_businesses)) + "\n")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--n", type=int, required=True)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--n-businesses", type=int, default=1000)
    p.add_argument("--output", required=True)
    a = p.parse_args()
    out = os.path.expanduser(a.output)
    generate(out, a.n, a.seed, a.n_businesses)
    print(f"wrote {a.n} synthetic reviews to {out} (seed={a.seed})")


if __name__ == "__main__":
    main()
