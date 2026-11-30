import csv, sys, math
from itertools import zip_longest

def close(x, y):
    if x == y:
        return True
    try:
        return math.isclose(float(x), float(y), rel_tol=1e-9, abs_tol=1e-12)
    except ValueError:
        return False

pa, pb = sys.argv[1], sys.argv[2]
n = bad = 0
with open(pa, newline="") as fa, open(pb, newline="") as fb:
    ra, rb = csv.reader(fa), csv.reader(fb)
    ha, hb = next(ra), next(rb)
    print("headers equal:", ha == hb)
    for x, y in zip_longest(ra, rb):
        if x is None or y is None:
            print("different number of rows after row", n)
            bad += 1
            break
        n += 1
        if len(x) != len(y) or not all(close(p, q) for p, q in zip(x, y)):
            bad += 1
            if bad <= 5:
                print("row", n, "differs:", x, y)
print("rows compared:", n, "differing rows:", bad)
print("TABLES MATCH:", bad == 0 and ha == hb)
