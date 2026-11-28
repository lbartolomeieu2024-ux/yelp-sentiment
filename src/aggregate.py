"""Group scored reviews by business and month, and combine partial tables.

This module takes the reviews read by src/reader.py and scored by
src/sentiment.py, groups them by key (business, month), and keeps six counters
per key, so the project can answer how sentiment changes per business and
month. It stores counts and sums, never means, because sums from different
workers can be added and means cannot.

merge and merge_into
--------------------
merge(total, partial) builds a new table on every call, so it copies every row
of the total again and again: the cost of one call grows with the size of the
total, even when the partial is small. merge_into adds the partial into the
total in place and only goes through the keys of the partial, so the cost of
one call grows with the size of the partial. Both give exactly the same
numbers, because they add the same counters in the same order.
Use merge_into when the total is a table that the caller owns and keeps (the
running total of the main process). Keep merge when the inputs must not change,
for example in Dask, which can reuse the input of a task.
"""

# Import the VADER functions of src/sentiment.py: score gives a number from -1
# to +1, and label turns that number into a class.
from src.sentiment import score, label


def star_class(stars):
    """Convert the stars the customer gave into the three classes VADER uses."""
    # This allows checking whether VADER agrees with the customer (n_agree), a
    # quality check in case VADER is wrong. One or two stars is a negative
    # review, three stars is neutral, and four or five stars is positive.
    if stars <= 2:
        return "negative"
    if stars == 3:
        return "neutral"
    return "positive"


def empty_row():
    """Return the six counters of a key that appears for the first time."""
    # All counters start at zero. n is how many reviews the key has; n_pos,
    # n_neu, and n_neg are how many VADER labelled positive, neutral, and
    # negative. sum adds the compound scores (0.0 because scores are decimals);
    # the mean is sum / n at the end. n_agree is how many times VADER's class
    # is the same as the star class.
    return {"n": 0,
            "n_pos": 0,
            "n_neu": 0,
            "n_neg": 0,
            "sum": 0.0,
            "n_agree": 0}


def process_batch(records):
    """Score a group of reviews and add them to the counters of their key."""
    # records is a list of (business_id, month, stars, text) from src/reader.py.
    # The function takes a group of reviews and not one, because everything is
    # copied between processes, so fewer, bigger tasks are sent. It returns
    # only six numbers per key and not the list of scores, so memory grows per
    # key and not per review, and little data is copied back to the main
    # process. The table starts empty: each worker has its own private table,
    # because processes do not share memory.
    agg = {}
    for business_id, month, stars, text in records:
        # Build the key of the review, for example ("B1", "2018-07"). The first
        # review of a key creates its row of zeros. row is the same row that is
        # stored in the table, not a copy.
        key = (business_id, month)
        if key not in agg:
            agg[key] = empty_row()
        row = agg[key]

        # Score the review with VADER. This is the slow part, because it runs
        # once per review. compound is a number between -1 (very negative) and
        # +1 (very positive); label gives its class: negative (<= -0.05),
        # neutral, or positive (>= 0.05).
        compound = score(text)
        cls = label(compound)

        # Update the counters of the key: one more review, and only one of the
        # three class counters goes up.
        row["n"] += 1
        if cls == "positive":
            row["n_pos"] += 1
        elif cls == "neutral":
            row["n_neu"] += 1
        else:
            row["n_neg"] += 1

        # Add the score to the running sum; the division happens only at the
        # end, in to_table. If VADER and the stars say the same, it counts as
        # an agreement.
        row["sum"] += compound
        if cls == star_class(stars):
            row["n_agree"] += 1

    # After all the reviews, return the complete table of this batch (a partial
    # aggregate).
    return agg


def merge(a, b):
    """Add two partial tables, for example from two workers, into a new one."""
    # merge only adds, because each counter is a sum, so the sum of the pieces
    # is the total. It runs in one process after the workers finish (the serial
    # part in Amdahl's law), so it has to be simple and fast. Build a new
    # table, so a and b are not changed: if they were changed, using them again
    # would count reviews twice.
    out = {}

    # Go through all the keys of a first, then all the keys of b.
    for part in (a, b):
        for key, row in part.items():
            # A key that is not in the result yet gets a row of zeros.
            if key not in out:
                out[key] = empty_row()

            # Add each counter of this part (n, n_pos, n_neu, n_neg, sum, and
            # n_agree) to the result.
            for name in row:
                out[key][name] += row[name]

    # Keys in only one table are copied and keys in both are added; an empty
    # table changes nothing.
    return out


def merge_into(a, b):
    """Add the partial table b into the table a, without building a new table."""
    # Go through the keys of the partial b only, never the whole table a, so
    # the cost of one call grows with the size of the partial.
    for key, row in b.items():
        # Look up the row of this key in a; None means a does not have it yet.
        target = a.get(key)
        if target is None:
            # Store a copy of the row for a new key, so a and b never share a
            # row.
            a[key] = dict(row)
        else:
            # Add each counter of b (n, n_pos, n_neu, n_neg, sum, and n_agree)
            # to the row that a already has.
            for name in row:
                target[name] += row[name]

    # Return the same table a, now updated, so that
    # total = merge_into(total, partial) also works.
    return a


def to_table(agg):
    """Turn the final counters into shares and means per (business, month)."""
    # Divide only here, once, at the end, because n is final only when all the
    # reviews have been added.
    rows = []

    # Sort by business and month, so every version gives the rows in the same
    # order. c holds the six counters of the key, and n is its number of
    # reviews, used to divide.
    for key in sorted(agg):
        business_id, month = key
        c = agg[key]
        n = c["n"]

        # The shares are the fractions of positive, neutral, and negative
        # reviews. mean_compound is the mean VADER score of the key, and
        # agreement is the fraction where VADER and the stars agree.
        rows.append({
            "business_id": business_id,
            "month": month,
            "n_reviews": n,
            "share_pos": c["n_pos"] / n,
            "share_neu": c["n_neu"] / n,
            "share_neg": c["n_neg"] / n,
            "mean_compound": c["sum"] / n,
            "agreement": c["n_agree"] / n,
        })

    # Return the list of rows, one per (business, month), ready to write to a
    # CSV.
    return rows
