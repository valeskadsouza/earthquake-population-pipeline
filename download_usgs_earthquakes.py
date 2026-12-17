import datetime as dt, os, sys, time, urllib.error, urllib.parse, urllib.request

API = "https://earthquake.usgs.gov/fdsnws/event/1/query"
OUT_DIR = os.path.join("data", "earthquakes")

def fetch(start, end):
    q = urllib.parse.urlencode({"format": "csv", "orderby": "time-asc",
                                "starttime": start.strftime("%Y-%m-%dT%H:%M:%S"),
                                "endtime": end.strftime("%Y-%m-%dT%H:%M:%S")})
    for attempt in range(4):
        try:
            with urllib.request.urlopen(f"{API}?{q}", timeout=120) as r:
                return r.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            if e.code == 400:          
                return None
            time.sleep(5 * (attempt + 1))
        except Exception:
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"failed {start} - {end}")

def fetch_window(start, end):
    text = fetch(start, end)
    lines = text.splitlines() if text else []
    if text is None or len(lines) - 1 >= 20000:
        mid = start + (end - start) / 2
        h1, r1 = fetch_window(start, mid)
        h2, r2 = fetch_window(mid, end)
        return h1 or h2, r1 + r2
    return (lines[0], lines[1:]) if lines else (None, [])

first = int(sys.argv[1]) if len(sys.argv) > 1 else 2015
last = int(sys.argv[2]) if len(sys.argv) > 2 else 2025
os.makedirs(OUT_DIR, exist_ok=True)
total = 0
for year in range(first, last + 1):
    path = os.path.join(OUT_DIR, f"earthquakes_{year}.csv")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            n = sum(1 for _ in f) - 1
        total += n
        print(year, "already downloaded:", n)
        continue
    header, rows = None, []
    for m in range(1, 13):
        h, r = fetch_window(dt.datetime(year, m, 1), dt.datetime(year + (m == 12), m % 12 + 1, 1))
        header = header or h
        rows += r
        print(f"  {year}-{m:02d}: {len(r):,}")
        time.sleep(0.5)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(header + "\n" + "\n".join(rows) + "\n")
    total += len(rows)
    print(f"{year}: {len(rows):,} rows (running total {total:,})")

print(f"TOTAL: {total:,} rows in {OUT_DIR}")
if total < 1_000_000:
    print("Under 1 million - run again with an earlier start year: python download_usgs_earthquakes.py 2012 2025")