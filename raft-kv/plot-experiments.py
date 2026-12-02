import argparse
import csv
import html
import math
import statistics
from collections import defaultdict
from pathlib import Path


MODES = ("RAFT", "RAFT-DA", "ALO")
MODE_COLORS = {"RAFT": "#2563eb", "RAFT-DA": "#f59e0b", "ALO": "#10b981"}
CHARTS = (
    ("throughput.svg", "Throughput", "OpsPerSecond", "Operations per second"),
    ("read-p95.svg", "Read tail latency", "ReadP95Ms", "95th percentile latency (ms)"),
    ("write-p95.svg", "Write tail latency", "WriteP95Ms", "95th percentile latency (ms)"),
    ("cpu.svg", "Average CPU utilization", "AverageCpuPercent", "Percent of total node CPU limit"),
    ("raft-payload-io.svg", "Raft payload I/O", "RaftPayloadIoBytes", "Bytes sent + received across nodes"),
    ("disk.svg", "Total disk usage", "TotalDiskBytes", "Bytes on disk across nodes"),
)


def load_rows(path):
    with path.open(newline="", encoding="utf-8-sig") as file:
        rows = list(csv.DictReader(file))
    if not rows:
        raise ValueError(f"No experiment rows found in {path}")
    return rows


def aggregate(rows, metric):
    grouped = defaultdict(list)
    for row in rows:
        key = (row["Mode"], int(row["NodeCount"]), int(row["WritePercent"]))
        grouped[key].append(float(row[metric]))
    result = []
    for mode in MODES:
        for node_count in (3, 5):
            for write_percent in (50, 5):
                key = (mode, node_count, write_percent)
                values = grouped.get(key)
                if values:
                    result.append((key, statistics.mean(values),
                                   statistics.stdev(values) if len(values) > 1 else 0.0,
                                   len(values)))
    return result


def number_label(value):
    if value >= 1_000_000:
        return f"{value / 1_000_000:.1f}M"
    if value >= 10_000:
        return f"{value / 1_000:.1f}k"
    if value >= 100:
        return f"{value:.0f}"
    return f"{value:.2f}"


def make_chart(output, title, metric, y_label, rows):
    values = aggregate(rows, metric)
    width = max(1200, 130 * len(values) + 150)
    height = 650
    left, right, top, bottom = 90, width - 35, 85, 485
    plot_width = right - left
    plot_height = bottom - top
    maximum = max((mean + deviation for _, mean, deviation, _ in values), default=0.0)
    maximum = maximum * 1.15 if maximum > 0 else 1.0
    tick_step = maximum / 5

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="{width / 2:.0f}" y="38" text-anchor="middle" font-family="Arial" font-size="24" font-weight="bold">{html.escape(title)}</text>',
        f'<text x="{width / 2:.0f}" y="64" text-anchor="middle" font-family="Arial" font-size="13" fill="#555">Mean across trials; ±1 standard deviation when at least two trials are available</text>',
        f'<text transform="translate(24 {top + plot_height / 2:.0f}) rotate(-90)" text-anchor="middle" font-family="Arial" font-size="13">{html.escape(y_label)}</text>',
    ]

    for tick in range(6):
        y = bottom - plot_height * tick / 5
        value = maximum * tick / 5
        parts.append(f'<line x1="{left}" y1="{y:.1f}" x2="{right}" y2="{y:.1f}" stroke="#e5e7eb"/>')
        parts.append(f'<text x="{left - 10}" y="{y + 4:.1f}" text-anchor="end" font-family="Arial" font-size="11" fill="#555">{number_label(value)}</text>')

    category_width = plot_width / max(1, len(values))
    bar_width = min(42, category_width * 0.48)
    for index, (key, mean, deviation, trials) in enumerate(values):
        mode, node_count, write_percent = key
        center = left + category_width * (index + 0.5)
        bar_height = mean / maximum * plot_height
        y = bottom - bar_height
        color = MODE_COLORS[mode]
        parts.append(f'<rect x="{center - bar_width / 2:.1f}" y="{y:.1f}" width="{bar_width:.1f}" height="{bar_height:.1f}" fill="{color}"><title>{html.escape(mode)}, {node_count} nodes, {write_percent}/{100 - write_percent} write/read, {trials} trials: {mean:.3f}</title></rect>')
        if deviation > 0:
            error = deviation / maximum * plot_height
            parts.append(f'<line x1="{center:.1f}" y1="{y - error:.1f}" x2="{center:.1f}" y2="{y + error:.1f}" stroke="#111" stroke-width="1.5"/>')
            parts.append(f'<line x1="{center - 5:.1f}" y1="{y - error:.1f}" x2="{center + 5:.1f}" y2="{y - error:.1f}" stroke="#111"/>')
            parts.append(f'<line x1="{center - 5:.1f}" y1="{y + error:.1f}" x2="{center + 5:.1f}" y2="{y + error:.1f}" stroke="#111"/>')
        label_y = min(bottom + 21, y - 7)
        parts.append(f'<text x="{center:.1f}" y="{label_y:.1f}" text-anchor="middle" font-family="Arial" font-size="10" fill="#111">{number_label(mean)}</text>')
        for line, label in enumerate((mode, f"{node_count} nodes", f"{write_percent}/{100 - write_percent} W/R")):
            parts.append(f'<text x="{center:.1f}" y="{bottom + 20 + line * 16}" text-anchor="middle" font-family="Arial" font-size="11" fill="#333">{html.escape(label)}</text>')

    legend_y = 565
    legend_start = max(left, (width - len(MODES) * 145) / 2)
    for index, mode in enumerate(MODES):
        x = legend_start + index * 145
        parts.append(f'<rect x="{x:.1f}" y="{legend_y}" width="14" height="14" fill="{MODE_COLORS[mode]}"/>')
        parts.append(f'<text x="{x + 20:.1f}" y="{legend_y + 12}" font-family="Arial" font-size="12">{mode}</text>')
    parts.append(f'<text x="{width / 2:.0f}" y="620" text-anchor="middle" font-family="Arial" font-size="11" fill="#555">Write/read ratios; generated workload uses a Zipfian key distribution</text>')
    parts.append("</svg>")
    output.write_text("\n".join(parts), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description="Generate SVG graphs from measured Raft experiment CSV.")
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--output-directory", required=True, type=Path)
    args = parser.parse_args()
    rows = load_rows(args.input)
    args.output_directory.mkdir(parents=True, exist_ok=True)

    generated = []
    for filename, title, metric, y_label in CHARTS:
        target = args.output_directory / filename
        make_chart(target, title, metric, y_label, rows)
        generated.append((filename, title))

    images = "\n".join(
        f'<section><h2>{html.escape(title)}</h2><a href="{html.escape(filename)}"><img src="{html.escape(filename)}" alt="{html.escape(title)} graph"></a></section>'
        for filename, title in generated
    )
    index = f"""<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Raft experiment graphs</title>
<style>body{{font-family:Arial,sans-serif;max-width:1400px;margin:2rem auto;padding:0 1rem;color:#222}}section{{margin:2rem 0}}img{{width:100%;height:auto;border:1px solid #ddd}}h1{{margin-bottom:.3rem}}.note{{color:#555}}</style></head>
<body><h1>Raft experiment graphs</h1>
<p class="note">Graphs are generated from the measured rows in results.csv. Bars show trial means; error bars show one standard deviation when at least two trials are available. A single trial cannot estimate variation. These are project measurements, not reconstructed article figures.</p>
{images}
</body></html>"""
    (args.output_directory / "graphs.html").write_text(index, encoding="utf-8")
    print(f"Generated {len(generated)} SVG charts and graphs.html in {args.output_directory}")


if __name__ == "__main__":
    main()
