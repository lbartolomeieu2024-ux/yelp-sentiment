"""Tests of the sample-size analysis (scripts/analysis/sample_representativeness.py)."""
import json
import sys

import numpy as np
import pytest

from scripts.analysis import sample_representativeness as sr


def test_required_n_and_relative_error_agree():
    n = sr.required_n(1.0, 0.01)
    assert n == 38415
    assert sr.relative_error(n, 1.0) == pytest.approx(0.01, rel=1e-3)


def test_required_n_grows_with_variability_and_precision():
    assert sr.required_n(2.0, 0.01) == pytest.approx(4 * sr.required_n(1.0, 0.01), rel=1e-3)
    assert sr.required_n(1.0, 0.005) == pytest.approx(4 * sr.required_n(1.0, 0.01), rel=1e-3)


def test_finite_population_correction_shrinks_the_error():
    assert sr.relative_error(500, 1.0, population=1000) < sr.relative_error(500, 1.0)
    assert sr.relative_error(1000, 1.0, population=1000) == 0.0


def test_ks_distance_is_small_for_a_random_subset_and_large_for_a_biased_one():
    rng = np.random.default_rng(0)
    population = rng.lognormal(4, 1, 50000).astype(int)
    pop_sorted = np.sort(population)
    random_part = rng.choice(population, 2000, replace=False)
    assert sr.ks_distance(random_part, pop_sorted) < 1.5 * sr.KS_95 / np.sqrt(2000)
    shortest = np.sort(population)[:2000]
    assert sr.ks_distance(shortest, pop_sorted) > 0.9 * (1 - 2000 / 50000) - 0.05


def test_ks_distance_is_not_inflated_by_tied_values():
    rng = np.random.default_rng(1)
    population = np.round(rng.lognormal(4.3, 0.8, 400000)).astype(int)
    pop_sorted = np.sort(population)
    gaps = [sr.ks_distance(rng.choice(population, 50000, replace=False), pop_sorted)
            for _ in range(5)]
    assert np.mean(gaps) < sr.KS_95 / np.sqrt(50000)


def test_fit_cost_model_recovers_a_power_law():
    words = np.arange(5, 500)
    seconds = 2e-6 * words ** 1.3
    a, b, scatter, r2 = sr.fit_cost_model(words, seconds)
    assert b == pytest.approx(1.3, abs=1e-6)
    assert a == pytest.approx(2e-6, rel=1e-6)
    assert scatter == pytest.approx(0.0, abs=1e-9)
    assert r2 == pytest.approx(1.0)


def test_estimated_cost_keeps_the_mean_of_the_model():
    words = np.full(200000, 100, dtype=np.int32)
    cost = sr.estimated_cost(words, 1e-6, 1.0, 0.5, seed=1)
    assert cost.mean() == pytest.approx(1e-6 * 100, rel=0.02)
    assert cost.std() > 0


def test_read_reviews_counts_words_and_stars(tmp_path):
    path = tmp_path / "r.json"
    rows = [{"text": "one two three", "stars": 5}, {"text": "hello", "stars": 1}]
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    words, stars, texts = sr.read_reviews(str(path))
    assert list(words) == [3, 1]
    assert list(stars) == [5, 1]
    assert texts == []
    assert sr.count_lines(str(path)) == 2


def test_simulation_error_falls_as_the_sample_grows():
    rng = np.random.default_rng(3)
    values = rng.lognormal(4, 1, 100000)
    rows = sr.simulate(values, [200, 2000], reps=100, seed=1)
    assert rows[1][1] < rows[0][1]


def test_main_writes_the_report(tmp_path, monkeypatch, capsys):
    rng = np.random.default_rng(5)
    full = tmp_path / "full.json"
    with open(full, "w") as f:
        for i in range(3000):
            n = int(rng.integers(1, 60))
            f.write(json.dumps({"text": " ".join(["good"] * n), "stars": int(rng.integers(1, 6))}) + "\n")
    out = tmp_path / "out"
    monkeypatch.setattr(sys, "argv", ["x", "--input", str(full), "--sample", str(full),
                                       "--cost-model", "words", "--out-dir", str(out), "--reps", "20"])
    sr.main()
    assert (out / "representativeness.txt").exists()
    assert (out / "sample_size_table.csv").exists()
    assert "Sample size needed" in capsys.readouterr().out
