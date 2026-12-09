"""How large must a random sample be to represent the full file?

The profiling jobs run on a sample of the reviews, not on all 6,990,280. A
profile measures how the time is shared between functions, and that share is
close to a mean over reviews. This script finds out how many reviews make that
mean reliable, using the real reviews, and checks the samples we have.

It does four things:

1. Reads the full file once and records, for every review, its length in words
   and its stars. The cost of scoring a review grows with its length, so the
   length is what makes some reviews much more expensive than others.
2. Measures the real VADER time of a small random subset of reviews, fits
   time = a * words^b, and uses it to give every review an estimated cost (with
   the scatter of the fit). With --cost-model words the cost is the word count.
3. Computes the sample size n = (z * CV / E)^2 for a relative error E at 95 %
   confidence, where CV is the standard deviation divided by the mean of the
   cost. It also checks it by simulation: it draws many random samples of each
   size and reports how far their means fall from the true mean.
4. Compares the samples you give with --sample against the full file (mean,
   Kolmogorov-Smirnov distance, stars), and shows what happens if one takes the
   first n lines of the file instead of a random sample.

Example (see jobs/sample_size.sbatch):
  python scripts/analysis/sample_representativeness.py \\
    --input ~/data/yelp/yelp_academic_dataset_review.json \\
    --sample ~/data/yelp/sample_10k.json --out-dir results/sample_size
"""
import argparse
import csv
import json
import math
import os
import random
import time

import numpy as np

Z95 = 1.959964  # two-sided 95 % normal quantile
KS_95 = 1.358  # critical value of sqrt(n) * D at the 5 % level


def count_lines(path):
    n = 0
    with open(path, "rb") as f:
        while True:
            block = f.read(1 << 24)
            if not block:
                return n
            n += block.count(b"\n")


def read_reviews(path, keep_prob=0.0, seed=0):
    """Return (words, stars, kept_texts). Keeps each text with probability keep_prob."""
    rng = random.Random(seed)
    words, stars, kept = [], [], []
    with open(path, "rb") as f:
        for line in f:
            if not line.strip():
                continue
            record = json.loads(line)
            text = record["text"]
            words.append(len(text.split()))
            stars.append(int(record["stars"]))
            if keep_prob and rng.random() < keep_prob:
                kept.append(text)
    return np.array(words, dtype=np.int32), np.array(stars, dtype=np.int8), kept


def required_n(cv, rel_err, z=Z95):
    """Reviews needed so that the sample mean is within rel_err of the true mean."""
    return int(math.ceil((z * cv / rel_err) ** 2))


def relative_error(n, cv, z=Z95, population=None):
    """Half-width of the 95 % interval of a mean, relative to the mean."""
    fpc = 1.0
    if population:
        fpc = math.sqrt(max(0.0, (population - n) / (population - 1)))
    return z * cv / math.sqrt(n) * fpc


def ks_distance(sample, population_sorted):
    """Largest gap between the distribution of the sample and of the full file.

    Word counts are integers, so many reviews share a value. The two cumulative
    distributions are therefore compared at each distinct value (just before and
    at the value), never inside a group of ties, which would inflate the gap.
    """
    xs = np.sort(np.asarray(sample))
    n = len(xs)
    total = len(population_sorted)
    values = np.unique(xs)
    gap = 0.0
    for side in ("left", "right"):
        f_sample = np.searchsorted(xs, values, side=side) / n
        f_pop = np.searchsorted(population_sorted, values, side=side) / total
        gap = max(gap, float(np.max(np.abs(f_sample - f_pop))))
    return gap


def fit_cost_model(words, seconds):
    """Fit seconds = a * words^b by least squares on the logs. Returns a, b, scatter, r2."""
    words = np.asarray(words, dtype=float)
    seconds = np.asarray(seconds, dtype=float)
    ok = (words >= 1) & (seconds > 0)
    x, y = np.log(words[ok]), np.log(seconds[ok])
    b, log_a = np.polyfit(x, y, 1)
    resid = y - (log_a + b * x)
    ss_tot = float(np.sum((y - y.mean()) ** 2))
    r2 = 1.0 - float(np.sum(resid ** 2)) / ss_tot if ss_tot else 0.0
    return math.exp(log_a), float(b), float(np.std(resid)), r2


def measure_vader(texts, repeats=1):
    """Time VADER on each text. Returns (words, seconds)."""
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
    analyzer = SentimentIntensityAnalyzer()
    analyzer.polarity_scores("warm up the lexicon")
    out_w, out_s = [], []
    for text in texts:
        best = None
        for _ in range(repeats):
            t0 = time.perf_counter()
            analyzer.polarity_scores(text)
            dt = time.perf_counter() - t0
            best = dt if best is None else min(best, dt)
        out_w.append(len(text.split()))
        out_s.append(best)
    return np.array(out_w), np.array(out_s)


def estimated_cost(words, a, b, scatter, seed=0):
    """Cost of every review: the fitted power law times the scatter seen in the fit."""
    rng = np.random.default_rng(seed)
    w = np.maximum(words.astype(float), 1.0)
    noise = rng.normal(0.0, scatter, size=len(w)) if scatter > 0 else 0.0
    return a * w ** b * np.exp(noise - scatter ** 2 / 2)


def simulate(values, sizes, reps, seed=0):
    """For each n, draw reps random samples and give the relative half-width of their means."""
    rng = np.random.default_rng(seed)
    true_mean = float(values.mean())
    rows = []
    for n in sizes:
        if n > len(values):
            continue
        means = np.array([values[rng.integers(0, len(values), n)].mean() for _ in range(reps)])
        lo, hi = np.percentile(means, [2.5, 97.5])
        rows.append((n, float((hi - lo) / 2 / true_mean), float(means.mean() / true_mean - 1)))
    return rows


def describe(values):
    return {"mean": float(values.mean()), "sd": float(values.std(ddof=1)),
            "cv": float(values.std(ddof=1) / values.mean()),
            "median": float(np.median(values)), "p90": float(np.percentile(values, 90)),
            "p99": float(np.percentile(values, 99)), "max": float(values.max())}


def compare_sample(name, w_sample, s_sample, words_sorted, words, stars):
    n = len(w_sample)
    mu, sd, big_n = float(words.mean()), float(words.std(ddof=1)), len(words)
    se = sd / math.sqrt(n) * math.sqrt((big_n - n) / (big_n - 1))
    z = (float(w_sample.mean()) - mu) / se if se > 0 else 0.0
    d = ks_distance(w_sample, words_sorted)
    crit = KS_95 / math.sqrt(n)
    gaps = []
    for k in range(1, 6):
        p = float((stars == k).mean())
        q = float((s_sample == k).mean())
        if 0 < p < 1:
            gaps.append(abs(q - p) / (Z95 * math.sqrt(p * (1 - p) / n)))
    return {"name": name, "n": n, "mean_words": float(w_sample.mean()), "z_mean": z,
            "ks": d, "ks_crit": crit, "stars_worst_ratio": max(gaps) if gaps else 0.0}


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--input", required=True, help="full JSON-lines file of reviews")
    p.add_argument("--sample", nargs="*", default=[], help="sample files to check")
    p.add_argument("--out-dir", default="results/sample_size")
    p.add_argument("--cost-model", choices=["vader", "words"], default="vader")
    p.add_argument("--calibration-n", type=int, default=3000,
                   help="reviews timed with VADER to fit the cost model")
    p.add_argument("--rel-err", type=float, nargs="*", default=[0.01, 0.02, 0.05])
    p.add_argument("--reps", type=int, default=300, help="simulated samples per size")
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    inp = os.path.expanduser(a.input)
    os.makedirs(a.out_dir, exist_ok=True)

    total = count_lines(inp)
    keep = min(1.0, 1.5 * a.calibration_n / total) if a.cost_model == "vader" else 0.0
    print(f"reading {total} reviews from {inp}", flush=True)
    words, stars, texts = read_reviews(inp, keep_prob=keep, seed=a.seed)
    big_n = len(words)

    lines = [f"Full file: {big_n} reviews", ""]
    if a.cost_model == "vader":
        random.Random(a.seed).shuffle(texts)
        w_cal, t_cal = measure_vader(texts[: a.calibration_n], repeats=3)
        coef_a, coef_b, scatter, r2 = fit_cost_model(w_cal, t_cal)
        cost = estimated_cost(words, coef_a, coef_b, scatter, a.seed)
        lines += [f"Cost model from {len(w_cal)} timed reviews: seconds = {coef_a:.3g} * words^{coef_b:.2f}"
                  f" (R^2 = {r2:.2f}, scatter of the log = {scatter:.2f})"]
    else:
        cost = words.astype(float)
        lines += ["Cost model: the cost of a review is its number of words"]
    lines.append("")

    stats = {"words per review": describe(words.astype(float)), "estimated cost": describe(cost)}
    for name, s in stats.items():
        lines.append(f"{name}: mean {s['mean']:.4g}, sd {s['sd']:.4g}, CV {s['cv']:.2f}, "
                     f"median {s['median']:.4g}, p90 {s['p90']:.4g}, p99 {s['p99']:.4g}, max {s['max']:.4g}")
    top = np.sort(cost)[::-1][: max(1, big_n // 100)].sum() / cost.sum()
    lines += [f"The longest 1 % of reviews carry {100 * top:.1f} % of the total cost.", ""]

    lines.append("Sample size needed (95 % confidence), n = (1.96 * CV / E)^2:")
    cv_cost = stats["estimated cost"]["cv"]
    for e in a.rel_err:
        lines.append(f"  relative error {100 * e:.0f} %: {required_n(cv_cost, e)} reviews "
                     f"(cost), {required_n(stats['words per review']['cv'], e)} (words)")
    lines.append("")

    sizes = [500, 1000, 2000, 5000, 10000, 20000, 50000, 100000, 200000]
    sim = simulate(cost, sizes, a.reps, a.seed)
    lines.append(f"Simulation: {a.reps} random samples of each size, estimated cost "
                 "(half-width of their 95 % range / true mean; bias):")
    table_rows = []
    for n, hw, bias in sim:
        clt = relative_error(n, cv_cost, population=big_n)
        lines.append(f"  n = {n:>7}: +/- {100 * hw:.2f} % (formula +/- {100 * clt:.2f} %), bias {100 * bias:+.2f} %")
        table_rows.append((n, hw, clt, bias))
    lines.append("")

    words_sorted = np.sort(words)
    checks = []
    for path in a.sample:
        w_s, s_s, _ = read_reviews(os.path.expanduser(path))
        checks.append(compare_sample(os.path.basename(path), w_s, s_s, words_sorted, words, stars))
    n_head = checks[0]["n"] if checks else 10000
    head = compare_sample(f"first {n_head} lines", words[:n_head], stars[:n_head], words_sorted, words, stars)
    lines.append("Comparison with the full file (z of the mean words: |z| < 1.96 is consistent with a random "
                 "sample; KS: distance below the limit is consistent; stars: worst gap as a multiple of the "
                 "expected 95 % margin, below 1 is consistent). A random sample goes over a limit by chance "
                 "about 1 time in 20:")
    for c in checks + [head]:
        lines.append(f"  {c['name']:<28} n = {c['n']:>6}  mean words {c['mean_words']:.1f}  z = {c['z_mean']:+.2f}  "
                     f"KS = {c['ks']:.4f} (limit {c['ks_crit']:.4f})  stars worst = {c['stars_worst_ratio']:.2f}")
    report = "\n".join(lines)
    print(report)

    with open(os.path.join(a.out_dir, "representativeness.txt"), "w") as f:
        f.write(report + "\n")
    with open(os.path.join(a.out_dir, "sample_size_table.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["n", "rel_half_width_simulated", "rel_half_width_formula", "bias"])
        w.writerows(table_rows)
    print(f"written to {a.out_dir}")


if __name__ == "__main__":
    main()
