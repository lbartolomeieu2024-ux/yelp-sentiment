"""Check saved-table validation without running any sentiment pipeline."""
import contextlib
import csv
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from src.validation import COLUMNS, validate_table


class TestValidation(unittest.TestCase):
    def setUp(self):
        self.folder = TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.reference = Path(self.folder.name) / "sequential.csv"
        self.output = Path(self.folder.name) / "candidate.csv"
        self.rows = [
            ["b1", "2024-01", 4, 0.5, 0.25, 0.25, 0.3, 0.75],
            ["b2", "2024-02", 2, 1.0, 0.0, 0.0, 0.9, 1.0],
        ]
        self.write(self.reference, self.rows)

    def write(self, path, rows, columns=COLUMNS):
        with path.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(columns)
            writer.writerows(rows)

    def test_reordered_rows_and_tiny_mean_difference_pass(self):
        self.rows[0][6] += 1e-13
        self.write(self.output, self.rows[::-1])
        with contextlib.redirect_stdout(io.StringIO()) as printed:
            self.assertEqual(validate_table(self.reference, self.output), 2)
        self.assertIn("VALIDATION PASS", printed.getvalue())

    def test_bad_outputs_fail(self):
        for change in ("count", "share", "mean", "nan", "inf", "duplicate",
                       "missing", "extra", "key", "header", "empty", "malformed"):
            with self.subTest(change=change):
                rows = [row[:] for row in self.rows]
                columns = COLUMNS
                if change == "count": rows[0][2] += 1
                if change == "share": rows[0][3] += 1e-13
                if change == "mean": rows[0][6] += 0.01
                if change == "nan": rows[0][6] = "nan"
                if change == "inf": rows[0][6] = "inf"
                if change == "duplicate": rows.append(rows[0][:])
                if change == "missing": rows.pop()
                if change == "extra": rows.append(["b3", *rows[0][1:]])
                if change == "key": rows[0][0] = "other"
                if change == "header": columns = ["wrong", *COLUMNS[1:]]
                if change == "empty": rows = []
                if change == "malformed": rows[0].pop()
                self.write(self.output, rows, columns)
                with self.assertRaises(ValueError):
                    validate_table(self.reference, self.output)

    def test_invalid_reference_fails(self):
        self.write(self.output, self.rows)
        for rows in ([], self.rows + [self.rows[0]], [[*self.rows[0][:6], "nan", 0.75]]):
            with self.subTest(rows=rows):
                self.write(self.reference, rows)
                with self.assertRaises(ValueError):
                    validate_table(self.reference, self.output)

    def test_cannot_compare_output_to_itself(self):
        with self.assertRaises(ValueError):
            validate_table(self.reference, self.reference)


if __name__ == "__main__":
    unittest.main()
