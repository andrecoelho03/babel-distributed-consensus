import os
import re
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np

# ── Parse log files ────────────────────────────────────────────────────────────

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
MIN_THR    = 2
MAX_THR    = 128

data = []

for filename in sorted(os.listdir(SCRIPT_DIR)):
    if not filename.endswith(".log"):
        continue

    match = re.search(r"(\d+)threads", filename)
    if not match:
        continue
    threads = int(match.group(1))
    if not (MIN_THR <= threads <= MAX_THR):
        continue

    filepath = os.path.join(SCRIPT_DIR, filename)
    throughput = read_lat = update_lat = read_ops = update_ops = None

    with open(filepath, "r") as f:
        for line in f:
            line = line.strip()
            if "[OVERALL], Throughput(ops/sec)," in line:
                throughput = float(line.split(",")[-1])
            elif line.startswith("[READ], AverageLatency(us),"):
                read_lat = float(line.split(",")[-1])
            elif line.startswith("[UPDATE], AverageLatency(us),"):
                update_lat = float(line.split(",")[-1])
            elif line.startswith("[READ], Operations,"):
                read_ops = int(line.split(",")[-1])
            elif line.startswith("[UPDATE], Operations,"):
                update_ops = int(line.split(",")[-1])

    if None in (throughput, read_lat, update_lat):
        continue

    total_ops = (read_ops or 1) + (update_ops or 1)
    avg_lat   = (read_lat * (read_ops or 1) + update_lat * (update_ops or 1)) / total_ops

    data.append(dict(
        threads=threads,
        throughput=throughput,
        avg_ms=avg_lat / 1000,
    ))

data.sort(key=lambda d: d["threads"])

if not data:
    raise SystemExit(f"No data found for {MIN_THR}–{MAX_THR} threads.")

print(f"Loaded {len(data)} data points: {[d['threads'] for d in data]} threads")

thr    = np.array([d["throughput"] for d in data])
avg_ms = np.array([d["avg_ms"]    for d in data])
labels = [f'{d["threads"]}t'       for d in data]

# ── Style ──────────────────────────────────────────────────────────────────────

BLUE = "#1A6FC4"
GRAY = "#455A64"
BG   = "#FFFFFF"

plt.rcParams.update({
    "font.family":       "DejaVu Sans",
    "axes.spines.top":   False,
    "axes.spines.right": False,
})

fig, ax = plt.subplots(figsize=(10, 6.5))
fig.patch.set_facecolor(BG)
ax.set_facecolor(BG)

ax.grid(True, which="major", color="#E0E6ED", linewidth=0.9, linestyle="--", zorder=0)
ax.set_axisbelow(True)

# ── Line + star markers ────────────────────────────────────────────────────────

ax.plot(thr, avg_ms, color=BLUE, linewidth=2.4, zorder=3,
        marker="*", markersize=18, markeredgewidth=0.8,
        markerfacecolor=BLUE, markeredgecolor=BLUE)

# ── Point labels ───────────────────────────────────────────────────────────────

for i, label in enumerate(labels):
    ax.annotate(
        label,
        xy=(thr[i], avg_ms[i]),
        xytext=(0, 14),
        textcoords="offset points",
        ha="center",
        fontsize=9.5,
        color=GRAY,
        fontweight="bold",
    )

# ── Axes ───────────────────────────────────────────────────────────────────────

ax.set_xlabel("Throughput  (ops/sec)", fontsize=12, labelpad=10,
              color=GRAY, fontweight="bold")
ax.set_ylabel("Average Latency  (ms)", fontsize=12, labelpad=10,
              color=GRAY, fontweight="bold")
ax.set_title(
    "Throughput vs Latency — MultiPaxos  (3-node cluster · 50 % read / 50 % update)\n"
    f"Client threads: {MIN_THR} → {MAX_THR}",
    fontsize=13, fontweight="bold", pad=16, color="#1A1A2E",
)

ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x/1_000:.0f}k"))
ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda y, _: f"{y:.2f} ms"))

pad = (avg_ms.max() - avg_ms.min()) * 0.5
ax.set_ylim(avg_ms.min() - pad, avg_ms.max() + pad * 2)

ax.tick_params(colors=GRAY, labelsize=10)
for spine in ax.spines.values():
    spine.set_edgecolor("#C8D0D8")

# ── Save & show ────────────────────────────────────────────────────────────────

out = os.path.join(SCRIPT_DIR, "throughput_latency_2to64.png")
plt.tight_layout()
plt.savefig(out, dpi=150, bbox_inches="tight")
print(f"Saved → {out}")
plt.show()
