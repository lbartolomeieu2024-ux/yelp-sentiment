"""Stream Yelp review records from a JSON-lines file."""

import json
from typing import Iterator, Tuple


def read_reviews(path: str) -> Iterator[Tuple[str, str, int, str]]:
    """Yield (business_id, month, stars, text), reading line by line."""
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            record = json.loads(line)
            yield (
                record["business_id"],
                record["date"][:7],
                int(record["stars"]),
                record["text"],
            )
