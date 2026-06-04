import csv, random, datetime

random.seed(42)
N = 2_000_000
devices = [f"device-{i}" for i in range(1, 9)]          # 8 devices
metrics = {"temperature": (75.0, 4.0),                  # name: (mean, stddev)
           "vibration":   (2.0, 0.3),
           "pressure":    (30.0, 1.5)}
start = datetime.datetime(2026, 1, 1)

with open("readings_big.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["reading_id", "device_id", "metric", "value", "reading_ts"])
    for i in range(1, N + 1):
        dev = random.choice(devices)
        metric = random.choice(list(metrics))
        base, sd = metrics[metric]
        val = random.gauss(base, sd)
        if random.random() < 0.001:                     # ~0.1% injected anomalies
            val += random.choice([-1, 1]) * sd * random.uniform(6, 12)
        ts = start + datetime.timedelta(seconds=random.randint(0, 30 * 24 * 3600))
        w.writerow([i, dev, metric, round(val, 4), ts.isoformat(sep=" ")])

print(f"wrote {N} rows to readings_big.csv")