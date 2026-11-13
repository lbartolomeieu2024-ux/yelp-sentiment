"""This python file takes the reviews read by reader.py and scored by sentiment.py and groups them by key (business,month) and keeps 6 counters per key so we can answer how sentiment changes per business and month"""

from src.sentiment import score, label  # VADER functions from sentiment.py: score gives a number from -1 to +1, label turns it into a class


#1 star class, converts the stars the customer gave into the 3 classes VADER uses,
# so we can check if VADER agrees with the customer (n_agree), as a quality check in case VADER is wrong
def star_class(stars):
    if stars <= 2:          # 1 or 2 stars is a negative review
        return "negative"
    if stars == 3:          # 3 stars is neutral
        return "neutral"
    return "positive"       # 4 or 5 stars is positive


#2 empty row, the 6 counters of a key that appears for the first time, all starting at 0
# we store counts and sums, never means, because sums from different workers can be added and means cannot
def empty_row():
    return {"n": 0,          # how many reviews the key has
            "n_pos": 0,      # how many VADER labelled positive
            "n_neu": 0,      # how many VADER labelled neutral
            "n_neg": 0,      # how many VADER labelled negative
            "sum": 0.0,      # sum of compound scores (0.0 because scores are decimals), the mean is sum / n at the end
            "n_agree": 0}    # how many times VADER's class is the same as the star class


#3 process batch, scores a group of reviews and adds them to the counters of their key
# it takes a group of reviews and not one, because between processes everything is copied, so we send fewer, bigger tasks
# it returns only 6 numbers per key and not the list of scores, so memory grows per key and not per review,
# and little data is copied back to the main process
def process_batch(records):  # records: list of (business_id, month, stars, text) from reader.py
    agg = {}  # the table starts empty, each worker has its own private table, because processes do not share memory
    for business_id, month, stars, text in records:  # one review at a time
        key = (business_id, month)   # the key of the review, for example ("B1", "2018-07")
        if key not in agg:           # if it is the first review of this key, we create its row of zeros
            agg[key] = empty_row()
        row = agg[key]               # the row of this key, where we add (it is the same row, not a copy)

#4 score the review with VADER (step 2), this is the slow part because it runs once per review
        compound = score(text)       # number between -1 (very negative) and +1 (very positive)
        cls = label(compound)        # class: negative (<= -0.05), neutral, or positive (>= 0.05)

#5 update the counters of the key
        row["n"] += 1                # one more review for this key
        if cls == "positive":        # only one of the 3 class counters goes up
            row["n_pos"] += 1
        elif cls == "neutral":
            row["n_neu"] += 1
        else:
            row["n_neg"] += 1
        row["sum"] += compound       # adds the score to the running sum, we divide only at the end in to_table
        if cls == star_class(stars): # if VADER and the stars say the same, it counts as an agreement
            row["n_agree"] += 1
    return agg  # after all the reviews, the complete table of this batch (a partial aggregate)

    #6 merge, adds two partial tables (for example from two workers) into one
# it only adds, because each counter is a sum, so the sum of the pieces is the total;
# it runs in one process after the workers finish (serial part in Amdahl law), so it has to be simple and fast
def merge(a, b):
    out = {}  # new table, so a and b are not changed (if we changed them, using them again would count reviews twice)
    for part in (a, b):                    # first all the keys of a, then all the keys of b
        for key, row in part.items():      # each key and its 6 counters
            if key not in out:             # if the key is not in the result yet, we create its row of zeros
                out[key] = empty_row()
            for name in row:               # n, n_pos, n_neu, n_neg, sum, n_agree
                out[key][name] += row[name]  # adds the counter of this part to the result
    return out  # keys in only one table are copied, keys in both are added; an empty table changes nothing

#7 to table, turns the final counters into the answer: shares and means per (business, month)
# we divide only here, once, at the end, because n is final only when all the reviews have been added
def to_table(agg):
    rows = []
    for key in sorted(agg):                    # sorted by business and month, so every version gives the rows in the same order
        business_id, month = key               # splits the key into its 2 parts
        c = agg[key]                           # the 6 counters of this key
        n = c["n"]                             # number of reviews, used to divide
        rows.append({
            "business_id": business_id,
            "month": month,
            "n_reviews": n,
            "share_pos": c["n_pos"] / n,       # fraction of positive reviews 
            "share_neu": c["n_neu"] / n,       # fraction of neutral reviews
            "share_neg": c["n_neg"] / n,       # fraction of negative reviews
            "mean_compound": c["sum"] / n,     # mean VADER score of the key
            "agreement": c["n_agree"] / n,     # fraction where VADER and the stars agree
        })
    return rows  # list of rows, one per (business, month), ready to write to a CSV