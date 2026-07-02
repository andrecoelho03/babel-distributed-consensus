#!/usr/bin/env python3

import argparse
import csv
import os
import re
import sys
import tempfile
from html import escape
from pathlib import Path

os.environ.setdefault("MPLCONFIGDIR", os.path.join(tempfile.gettempdir(), "matplotlib-cache"))
os.environ.setdefault("XDG_CACHE_HOME", os.path.join(tempfile.gettempdir(), "font-cache"))

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CLIENT_LOG = PROJECT_ROOT / "client" / "client.log"

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ModuleNotFoundError:
    matplotlib = None
    plt = None


STATUS_RE = re.compile(
    r"(?P<elapsed>\d+)\s+sec:\s+"
    r"(?P<ops>\d+)\s+operations;\s+"
    r"(?P<throughput>[0-9.]+)\s+current ops/sec;"
)
STATUS_LATENCY_RE = re.compile(r"\[(READ|UPDATE|INSERT|SCAN)\s+AverageLatency\(us\)=([0-9.]+)\]")


def parse_csv_line(line):
    try:
        parts = next(csv.reader([line], skipinitialspace=True))
    except csv.Error:
        return None
    if len(parts) < 3:
        return None
    section = parts[0].strip()
    if not section.startswith("[") or not section.endswith("]"):
        return None
    return section[1:-1], parts[1].strip(), parts[2].strip()


def parse_summary(lines):
    throughput = None
    operations = {}
    avg_latency_us = {}

    for line in lines:
        parsed = parse_csv_line(line)
        if parsed is None:
            continue

        section, metric, value = parsed
        if section == "OVERALL" and metric == "Throughput(ops/sec)":
            throughput = float(value)
        elif section in {"READ", "UPDATE", "INSERT", "SCAN"}:
            if metric == "Operations":
                operations[section] = int(float(value))
            elif metric == "AverageLatency(us)":
                avg_latency_us[section] = float(value)

    return throughput, operations, avg_latency_us


def selected_latency_ms(avg_latency_us, operations, operation):
    selected = []
    if operation == "combined":
        selected = [op for op in ("READ", "UPDATE", "INSERT", "SCAN") if op in avg_latency_us]
    else:
        op = operation.upper()
        if op in avg_latency_us:
            selected = [op]

    if not selected:
        return None

    if operation == "combined":
        weighted_total = 0.0
        weight_sum = 0
        for op in selected:
            weight = operations.get(op, 1)
            weighted_total += avg_latency_us[op] * weight
            weight_sum += weight
        if weight_sum > 0:
            return weighted_total / weight_sum / 1000.0

    return sum(avg_latency_us[op] for op in selected) / len(selected) / 1000.0


def parse_status_points(lines, operation, source):
    points = []
    previous_elapsed = None
    previous_ops = None
    for line in lines:
        status = STATUS_RE.search(line)
        if status is None:
            continue

        elapsed = int(status.group("elapsed"))
        ops = int(status.group("ops"))
        ops_delta = None if previous_ops is None else ops - previous_ops
        elapsed_delta = None if previous_elapsed is None else elapsed - previous_elapsed

        latencies = {op: float(value) for op, value in STATUS_LATENCY_RE.findall(line)}
        if operation == "combined":
            selected = [latencies[op] for op in ("READ", "UPDATE", "INSERT", "SCAN") if op in latencies]
        else:
            value = latencies.get(operation.upper())
            selected = [] if value is None else [value]

        if not selected:
            continue

        points.append(
            {
                "throughput": float(status.group("throughput")),
                "latency_ms": sum(selected) / len(selected) / 1000.0,
                "label": f"{source}:{elapsed}s",
                "elapsed": elapsed,
                "operations": ops,
                "ops_delta": ops_delta,
                "elapsed_delta": elapsed_delta,
                "is_partial_interval": False,
                "source": source,
            }
        )
        previous_elapsed = elapsed
        previous_ops = ops
    return points


def load_points(paths, mode, operation):
    timeline_points = []
    summary_points = []

    for path in paths:
        if path == "-":
            text = sys.stdin.read()
            source = "stdin"
        else:
            text = Path(path).read_text(errors="replace")
            source = Path(path).stem
        lines = text.splitlines()

        timeline_points.extend(parse_status_points(lines, operation, source))

        throughput, operations, avg_latency_us = parse_summary(lines)
        latency_ms = selected_latency_ms(avg_latency_us, operations, operation)
        if throughput is not None and latency_ms is not None:
            summary_points.append(
                {
                    "throughput": throughput,
                    "latency_ms": latency_ms,
                    "label": source,
                    "elapsed": None,
                    "operations": sum(operations.values()) if operations else None,
                    "ops_delta": None,
                    "elapsed_delta": None,
                    "is_partial_interval": False,
                    "source": source,
                }
            )

    if mode == "timeline":
        return timeline_points
    if mode == "summary":
        return summary_points
    return timeline_points if timeline_points else summary_points


def write_points_csv(points, output):
    csv_path = Path(output).with_suffix(".csv")
    with csv_path.open("w", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "throughput",
                "latency_ms",
                "label",
                "elapsed",
                "operations",
                "ops_delta",
                "elapsed_delta",
                "is_partial_interval",
                "source",
            ],
        )
        writer.writeheader()
        writer.writerows(points)
    return csv_path


def flag_partial_intervals(points, min_interval_ops):
    if min_interval_ops is None:
        return points

    flagged = []
    for point in points:
        point = dict(point)
        ops_delta = point.get("ops_delta")
        point["is_partial_interval"] = (
            point.get("elapsed") is not None
            and ops_delta is not None
            and ops_delta < min_interval_ops
        )
        flagged.append(point)
    return flagged


def filter_partial_intervals(points, min_interval_ops):
    flagged = flag_partial_intervals(points, min_interval_ops)
    if min_interval_ops is None:
        return flagged
    return [point for point in flagged if not point["is_partial_interval"]]


def scale(value, min_value, max_value, start, end):
    if max_value == min_value:
        return (start + end) / 2
    return start + (value - min_value) * (end - start) / (max_value - min_value)


def plot_points_svg(points, output, title, annotate, style):
    output_path = Path(output)
    if output_path.suffix.lower() != ".svg":
        output_path = output_path.with_suffix(".svg")

    points = sorted(points, key=lambda p: p["throughput"])
    xs = [p["throughput"] for p in points]
    ys = [p["latency_ms"] for p in points]
    min_x, max_x = min(xs), max(xs)
    min_y, max_y = min(ys), max(ys)

    width, height = 1000, 620
    left, right, top, bottom = 95, 45, 70, 85
    plot_w = width - left - right
    plot_h = height - top - bottom

    svg_points = []
    for point in points:
        x = scale(point["throughput"], min_x, max_x, left, left + plot_w)
        y = scale(point["latency_ms"], min_y, max_y, top + plot_h, top)
        svg_points.append((x, y, point))

    if style == "nova":
        polyline = " ".join(f"{x:.2f},{y:.2f}" for x, y, _ in svg_points)
        markers = []
        labels = []
        for x, y, point in svg_points:
            markers.append(
                f'<text x="{x:.2f}" y="{y + 5:.2f}" text-anchor="middle" '
                f'font-size="24" font-family="Arial, sans-serif" fill="#3569b7">*</text>'
            )
            if annotate:
                labels.append(
                    f'<text x="{x + 8:.2f}" y="{y - 8:.2f}" font-size="12" '
                    f'font-family="Arial, sans-serif" fill="#333">{escape(point["label"])}</text>'
                )

        svg = f'''<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">
  <defs>
    <marker id="arrow" markerWidth="10" markerHeight="10" refX="8" refY="3" orient="auto" markerUnits="strokeWidth">
      <path d="M0,0 L0,6 L9,3 z" fill="#3569b7"/>
    </marker>
  </defs>
  <rect width="100%" height="100%" fill="white"/>
  <text x="{width / 2}" y="42" text-anchor="middle" font-family="Arial, sans-serif" font-size="32">{escape(title)}</text>
  <line x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" y2="{top + plot_h}" stroke="#3569b7" stroke-width="2.5" marker-end="url(#arrow)"/>
  <line x1="{left}" y1="{top + plot_h}" x2="{left}" y2="{top}" stroke="#3569b7" stroke-width="2.5" marker-end="url(#arrow)"/>
  <polyline points="{polyline}" fill="none" stroke="#3569b7" stroke-width="1.4"/>
  {''.join(markers)}
  {''.join(labels)}
  <text x="{left + plot_w / 2}" y="{height - 28}" text-anchor="middle" font-family="Arial, sans-serif" font-size="19" font-weight="700">Throughput (Ops/s)</text>
  <text x="34" y="{top + plot_h / 2}" text-anchor="middle" font-family="Arial, sans-serif" font-size="19" font-weight="700" transform="rotate(-90 34 {top + plot_h / 2})">Latency (ms)</text>
</svg>
'''
        output_path.write_text(svg)
        return output_path

    polyline = " ".join(f"{x:.2f},{y:.2f}" for x, y, _ in svg_points)
    circles = []
    labels = []
    for x, y, point in svg_points:
        circles.append(
            f'<text x="{x:.2f}" y="{y + 5:.2f}" text-anchor="middle" '
            f'font-size="24" fill="#3569b7">*</text>'
        )
        if annotate:
            labels.append(
                f'<text x="{x + 8:.2f}" y="{y - 8:.2f}" font-size="12" fill="#333">'
                f'{escape(point["label"])}</text>'
            )

    svg = f'''<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">
  <rect width="100%" height="100%" fill="white"/>
  <text x="{width / 2}" y="38" text-anchor="middle" font-family="Arial, sans-serif" font-size="28">{escape(title)}</text>
  <line x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" y2="{top + plot_h}" stroke="#3569b7" stroke-width="2"/>
  <line x1="{left}" y1="{top + plot_h}" x2="{left}" y2="{top}" stroke="#3569b7" stroke-width="2"/>
  <polyline points="{polyline}" fill="none" stroke="#3569b7" stroke-width="2"/>
  {''.join(circles)}
  {''.join(labels)}
  <text x="{left + plot_w / 2}" y="{height - 25}" text-anchor="middle" font-family="Arial, sans-serif" font-size="18">Throughput (Ops/s)</text>
  <text x="28" y="{top + plot_h / 2}" text-anchor="middle" font-family="Arial, sans-serif" font-size="18" transform="rotate(-90 28 {top + plot_h / 2})">Latency (ms)</text>
  <text x="{left}" y="{top + plot_h + 24}" text-anchor="middle" font-family="Arial, sans-serif" font-size="12">{min_x:.0f}</text>
  <text x="{left + plot_w}" y="{top + plot_h + 24}" text-anchor="middle" font-family="Arial, sans-serif" font-size="12">{max_x:.0f}</text>
  <text x="{left - 12}" y="{top + plot_h}" text-anchor="end" font-family="Arial, sans-serif" font-size="12">{min_y:.2f}</text>
  <text x="{left - 12}" y="{top + 4}" text-anchor="end" font-family="Arial, sans-serif" font-size="12">{max_y:.2f}</text>
</svg>
'''
    output_path.write_text(svg)
    return output_path


def plot_points(points, output, title, annotate, log_y, style):
    points = sorted(points, key=lambda p: p["throughput"])
    if plt is None:
        return plot_points_svg(points, output, title, annotate, style)

    xs = [p["throughput"] for p in points]
    ys = [p["latency_ms"] for p in points]

    if style == "nova":
        fig, ax = plt.subplots(figsize=(10, 5.8), dpi=140)
        ax.plot(xs, ys, color="#3569b7", marker="*", markersize=10, linewidth=1.1)
        ax.scatter(xs, ys, color="#3569b7", marker="*", s=85, zorder=3)

        ax.set_title(title, fontsize=26, pad=18)
        ax.set_xlabel("Throughput (Ops/s)", fontsize=12, fontweight="bold", labelpad=12)
        ax.set_ylabel("Latency (ms)", fontsize=12, fontweight="bold", labelpad=12)
        ax.grid(False)
        ax.tick_params(bottom=False, left=False, labelbottom=False, labelleft=False)

        for spine in ax.spines.values():
            spine.set_visible(False)

        ax.annotate(
            "",
            xy=(1.02, 0),
            xytext=(-0.03, 0),
            xycoords="axes fraction",
            arrowprops=dict(arrowstyle="-|>", color="#3569b7", lw=1.5),
        )
        ax.annotate(
            "",
            xy=(0, 1.02),
            xytext=(0, -0.04),
            xycoords="axes fraction",
            arrowprops=dict(arrowstyle="-|>", color="#3569b7", lw=1.5),
        )
    else:
        plt.figure(figsize=(9, 5.5), dpi=140)
        ax = plt.gca()
        ax.plot(xs, ys, color="#3569b7", marker="*", markersize=9, linewidth=1.4)
        ax.scatter(xs, ys, color="#3569b7", marker="*", s=65)
        ax.set_title(title)
        ax.set_xlabel("Throughput (Ops/s)")
        ax.set_ylabel("Latency (ms)")
        ax.grid(True, linestyle="--", alpha=0.35)

    if annotate:
        for point in points:
            ax.annotate(
                point["label"],
                (point["throughput"], point["latency_ms"]),
                textcoords="offset points",
                xytext=(5, 5),
                fontsize=7,
            )

    if log_y:
        ax.set_yscale("log")
    plt.tight_layout()
    plt.savefig(output)
    plt.close()
    return Path(output)


def main():
    parser = argparse.ArgumentParser(
        description="Generate a throughput-latency plot from YCSB output files."
    )
    parser.add_argument(
        "files",
        nargs="*",
        help=f"YCSB output files to parse, or '-' for stdin. Default: {DEFAULT_CLIENT_LOG}",
    )
    parser.add_argument("-o", "--output", default="throughput-latency.png", help="Output image path")
    parser.add_argument(
        "--mode",
        choices=("auto", "summary", "timeline"),
        default="auto",
        help="summary: one point per file; timeline: current ops/sec lines; auto: timeline if present",
    )
    parser.add_argument(
        "--operation",
        choices=("combined", "read", "update", "insert", "scan"),
        default="combined",
        help="Latency series to plot",
    )
    parser.add_argument("--title", default="Throughput-Latency Plot")
    parser.add_argument("--annotate", action="store_true", help="Add labels next to points")
    parser.add_argument("--log-y", action="store_true", help="Use logarithmic latency axis")
    parser.add_argument(
        "--style",
        choices=("default", "nova"),
        default="default",
        help="Plot style. 'nova' uses a presentation-like blue arrow-axis style.",
    )
    parser.add_argument(
        "--min-interval-ops",
        type=int,
        default=None,
        help="Drop timeline samples whose interval completed fewer than N operations.",
    )
    parser.add_argument(
        "--drop-last-sample",
        action="store_true",
        help="Drop the final YCSB status sample, useful when it is only a short partial interval",
    )
    parser.add_argument("--csv", action="store_true", help="Also write parsed points as CSV")
    args = parser.parse_args()

    if not args.files:
        args.files = [str(DEFAULT_CLIENT_LOG)]

    csv_points = flag_partial_intervals(load_points(args.files, args.mode, args.operation), args.min_interval_ops)
    points = [point for point in csv_points if not point["is_partial_interval"]]
    if args.drop_last_sample and len(points) > 1 and all(point["elapsed"] is not None for point in points):
        points = sorted(points, key=lambda p: p["elapsed"])[:-1]
    if not points:
        print("No usable YCSB points found.", file=sys.stderr)
        print("Tip: pass files containing either '[OVERALL], Throughput' summaries or YCSB status lines.", file=sys.stderr)
        return 1

    output_path = plot_points(points, args.output, args.title, args.annotate, args.log_y, args.style)
    print(f"Wrote {output_path} with {len(points)} point(s).")
    if args.csv:
        csv_path = write_points_csv(csv_points, args.output)
        print(f"Wrote {csv_path}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
