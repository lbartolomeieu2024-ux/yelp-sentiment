from src.timing import timer, get_times

with timer("read"):
    batch = list(read_reviews(path))   # measures reading
with timer("score"):
    agg = process_batch(batch)         # measures scoring + counting
print(get_times())                     