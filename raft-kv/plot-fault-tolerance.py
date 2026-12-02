import argparse
import csv
import html
import statistics
from collections import defaultdict
from pathlib import Path


PHASES = (
    ("baseline", "Baseline", "#2563eb"),
    ("follower-down", "Follower offline", "#f59e0b"),
    ("follower-recovered", "Follower rejoined", "#10b981"),
    ("leader-failover", "Leader failover", "#dc2626"),
    ("cluster-recovered", "Cluster recovered", "#10b981"),
)


def read_csv(path):
    with path.open(newline="", encoding="utf-8-sig") as file:
        rows = list(csv.DictReader(file))
    if not rows:
        raise ValueError(f"No measurement rows found in {path}")
    return rows


def write_chart(observations, events, output):
    width, height = 1200, 700
    left, right, top, bottom = 85, 1150, 80, 455
    plot_width, plot_height = right - left, bottom - top
    max_time = max(
        [float(row["ElapsedMs"]) for row in observations]
        + [float(event["ElapsedMs"]) for event in events]
    )
    max_latency = max(float(row["LatencyMs"]) for row in observations)
    max_latency = max(max_latency * 1.15, 1.0)
    phases = defaultdict(list)
    for row in observations:
        phases[row["Phase"]].append(row)

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        '<text x="600" y="35" text-anchor="middle" font-family="Arial" font-size="24" font-weight="bold">RAFT reliability: failures, quorum loss, and recovery</text>',
        '<text x="600" y="59" text-anchor="middle" font-family="Arial" font-size="13" fill="#555">Write latency over time; shaded regions mark leader election, quorum loss, and full-cluster restart</text>',
        f'<text transform="translate(24 {top + plot_height / 2}) rotate(-90)" text-anchor="middle" font-family="Arial" font-size="13">Write or leader-check duration (ms)</text>',
        f'<text x="{(left + right) / 2}" y="505" text-anchor="middle" font-family="Arial" font-size="13">Elapsed experiment time (seconds)</text>',
    ]

    for tick in range(6):
        y = bottom - plot_height * tick / 5
        latency = max_latency * tick / 5
        x = left + plot_width * tick / 5
        elapsed = max_time * tick / 5
        parts.append(f'<line x1="{left}" y1="{y:.1f}" x2="{right}" y2="{y:.1f}" stroke="#e5e7eb"/>')
        parts.append(f'<text x="{left - 10}" y="{y + 4:.1f}" text-anchor="end" font-family="Arial" font-size="11" fill="#555">{latency:.0f}</text>')
        parts.append(f'<text x="{x:.1f}" y="{bottom + 20}" text-anchor="middle" font-family="Arial" font-size="11" fill="#555">{elapsed / 1000:.1f}</text>')

    legend_x = left
    for phase, label, color in PHASES:
        rows = phases.get(phase, [])
        if not rows:
            continue
        start = min(float(row["ElapsedMs"]) for row in rows)
        end = max(float(row["ElapsedMs"]) for row in rows)
        x0 = left + start / max_time * plot_width
        x1 = left + end / max_time * plot_width
        parts.append(f'<rect x="{x0:.1f}" y="{top}" width="{max(2, x1 - x0):.1f}" height="{plot_height}" fill="{color}" opacity="0.07"/>')
        parts.append(f'<text x="{(x0 + x1) / 2:.1f}" y="{bottom + 43}" text-anchor="middle" font-family="Arial" font-size="10" fill="#333">{html.escape(label)}</text>')

        for row in rows:
            x = left + float(row["ElapsedMs"]) / max_time * plot_width
            latency = float(row["LatencyMs"])
            y = bottom - latency / max_latency * plot_height
            marker = "#111827" if row["Succeeded"] == "1" else "#dc2626"
            parts.append(
                f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3.5" fill="{marker}">'
                f'<title>{html.escape(label)}; {html.escape(row["Kind"])}; duration {latency:.2f} ms; '
                f'{row["Attempts"]} attempts; success {row["Succeeded"]}; {html.escape(row["Error"])}</title></circle>'
            )

    event_times = {event["Event"]: float(event["ElapsedMs"]) for event in events}
    if "leader-killed" in event_times and "leader-recovered" in event_times:
        x0 = left + event_times["leader-killed"] / max_time * plot_width
        x1 = left + event_times["leader-recovered"] / max_time * plot_width
        parts.append(f'<rect x="{x0:.1f}" y="{top}" width="{max(2, x1 - x0):.1f}" height="{plot_height}" fill="#dc2626" opacity="0.16"/>')
        parts.append(f'<line x1="{x0:.1f}" y1="{top}" x2="{x0:.1f}" y2="{bottom}" stroke="#991b1b" stroke-dasharray="6 4"/>')
        parts.append(f'<line x1="{x1:.1f}" y1="{top}" x2="{x1:.1f}" y2="{bottom}" stroke="#991b1b" stroke-dasharray="6 4"/>')
        parts.append(f'<text x="{min(x0 + 5, right - 155):.1f}" y="{top + 14}" font-family="Arial" font-size="11" fill="#991b1b">Leader outage / election</text>')
    if "quorum-lost" in event_times and "quorum-restored" in event_times:
        x0 = left + event_times["quorum-lost"] / max_time * plot_width
        x1 = left + event_times["quorum-restored"] / max_time * plot_width
        parts.append(f'<rect x="{x0:.1f}" y="{top}" width="{max(2, x1 - x0):.1f}" height="{plot_height}" fill="#7c3aed" opacity="0.14"/>')
        parts.append(f'<line x1="{x0:.1f}" y1="{top}" x2="{x0:.1f}" y2="{bottom}" stroke="#6d28d9" stroke-dasharray="6 4"/>')
        parts.append(f'<line x1="{x1:.1f}" y1="{top}" x2="{x1:.1f}" y2="{bottom}" stroke="#6d28d9" stroke-dasharray="6 4"/>')
        parts.append(f'<text x="{min(x0 + 5, right - 150):.1f}" y="{top + 30}" font-family="Arial" font-size="11" fill="#6d28d9">Majority unavailable</text>')
    if "cluster-crash-start" in event_times and "cluster-restarted" in event_times:
        x0 = left + event_times["cluster-crash-start"] / max_time * plot_width
        x1 = left + event_times["cluster-restarted"] / max_time * plot_width
        parts.append(f'<rect x="{x0:.1f}" y="{top}" width="{max(2, x1 - x0):.1f}" height="{plot_height}" fill="#0891b2" opacity="0.14"/>')
        parts.append(f'<line x1="{x0:.1f}" y1="{top}" x2="{x0:.1f}" y2="{bottom}" stroke="#0e7490" stroke-dasharray="6 4"/>')
        parts.append(f'<line x1="{x1:.1f}" y1="{top}" x2="{x1:.1f}" y2="{bottom}" stroke="#0e7490" stroke-dasharray="6 4"/>')
        parts.append(f'<text x="{min(x0 + 5, right - 150):.1f}" y="{top + 46}" font-family="Arial" font-size="11" fill="#0e7490">Full-cluster restart</text>')

    legend_y = 565
    parts.extend((
        f'<circle cx="465" cy="{legend_y}" r="4" fill="#111827"/>',
        f'<text x="475" y="{legend_y + 4}" font-family="Arial" font-size="12">successful write</text>',
        f'<circle cx="620" cy="{legend_y}" r="4" fill="#dc2626"/>',
        f'<text x="630" y="{legend_y + 4}" font-family="Arial" font-size="12">no stable leader / failed write</text>',
    ))
    recovery = next((float(event["RecoveryMs"]) for event in events if event["Event"] == "leader-recovered"), 0.0)
    summary = defaultdict(list)
    for row in observations:
        summary[row["Phase"]].append(row)
    table_y = 590
    for index, (phase, label, _) in enumerate(PHASES):
        rows = summary.get(phase, [])
        if not rows:
            continue
        write_rows = [row for row in rows if row["Kind"] == "write"]
        probes = [row for row in rows if row["Kind"] == "leader-probe"]
        successes = sum(int(row["Succeeded"]) for row in write_rows)
        mean_latency = statistics.mean(float(row["LatencyMs"]) for row in write_rows)
        detail = f"{successes}/{len(write_rows)} writes succeeded; {len(probes)} no-leader checks; mean write {mean_latency:.1f} ms"
        if phase == "leader-failover":
            detail += f"; leader recovery {recovery:.0f} ms"
        parts.append(f'<text x="85" y="{table_y + index * 16}" font-family="Arial" font-size="11" fill="#333">{html.escape(label)}: {html.escape(detail)}</text>')

    parts.append("</svg>")
    output.write_text("\n".join(parts), encoding="utf-8")


def write_report(observations, events, output_directory):
    phase_rows = defaultdict(list)
    for row in observations:
        phase_rows[row["Phase"]].append(row)
    recovery = next((float(event["RecoveryMs"]) for event in events if event["Event"] == "leader-recovered"), 0.0)
    rows = []
    for phase, label, _ in PHASES:
        samples = phase_rows.get(phase, [])
        if not samples:
            continue
        write_samples = [sample for sample in samples if sample["Kind"] == "write"]
        probes = [sample for sample in samples if sample["Kind"] == "leader-probe"]
        successes = sum(int(sample["Succeeded"]) for sample in write_samples)
        rows.append({
            "Phase": phase,
            "WriteOperations": len(write_samples),
            "Succeeded": successes,
            "FailedWrites": len(write_samples) - successes,
            "NoLeaderChecks": len(probes),
            "MeanWriteLatencyMs": statistics.mean(float(sample["LatencyMs"]) for sample in write_samples),
            "P95WriteLatencyMs": sorted(float(sample["LatencyMs"]) for sample in write_samples)[
                max(0, int(len(write_samples) * 0.95 + 0.999999) - 1)
            ],
            "LeaderRecoveryMs": recovery if phase == "leader-failover" else "",
        })
    with (output_directory / "fault-summary.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    chart = "fault-tolerance.svg"
    write_chart(observations, events, output_directory / chart)
    table = "".join(
        "<tr>" + "".join(
            f"<td>{html.escape(str(row[key]))}</td>"
            for key in ("Phase", "WriteOperations", "Succeeded", "FailedWrites", "NoLeaderChecks", "MeanWriteLatencyMs", "P95WriteLatencyMs", "LeaderRecoveryMs")
        ) + "</tr>"
        for row in rows
    )
    event_table = "".join(
        "<tr>" + "".join(
            f"<td>{html.escape(str(event[key]))}</td>"
            for key in ("Event", "ElapsedMs", "RecoveryMs", "Detail")
        ) + "</tr>"
        for event in events
    )
    index = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>RAFT fault-tolerance experiment</title>
<style>body{{font-family:Arial,sans-serif;max-width:1250px;margin:2rem auto;padding:0 1rem;color:#222}}img{{width:100%;height:auto;border:1px solid #ddd}}table{{border-collapse:collapse;width:100%;margin:1rem 0}}th,td{{border:1px solid #ddd;padding:.5rem;text-align:right}}th:first-child,td:first-child{{text-align:left}}.note{{color:#555}}</style></head>
<body><h1>RAFT fault-tolerance experiment</h1>
<p class="note">A 3-node RAFT cluster is tested with one follower offline, through leader failover and restart, during a majority outage where writes and safe reads must return HTTP 503, and through a simultaneous full-cluster crash/restart with persistent volumes retained. Nodes are restored and caught up, then every acknowledged write is read back and checked. Red points are leader checks during election; shaded intervals mark outages and recovery. This is crash-fault evidence for this implementation, not a proof of production reliability.</p>
<img src="{chart}" alt="RAFT write latency across follower failure, quorum loss, and cluster restart">
<table><thead><tr><th>Phase</th><th>Write operations</th><th>Writes succeeded</th><th>Failed writes</th><th>No-leader checks</th><th>Mean write ms</th><th>p95 write ms</th><th>Leader recovery ms</th></tr></thead><tbody>{table}</tbody></table>
<h2>Fault, quorum, and integrity events</h2>
<table><thead><tr><th>Event</th><th>Elapsed ms</th><th>Recovery ms</th><th>Detail</th></tr></thead><tbody>{event_table}</tbody></table>
<p>Leader checks are sampled every 200 ms while no stable replacement is available; they are not client write attempts. Leader recovery time is measured from the leader's forced stop to the first successful write through the replacement. The integrity event records the number of acknowledged keys read back after recovery. See <a href="fault-observations.csv">individual measurements</a>, <a href="fault-events.csv">fault and integrity events</a>, and <a href="fault-summary.csv">phase summary</a>.</p>
</body></html>"""
    (output_directory / "fault-tolerance.html").write_text(index, encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description="Graph RAFT write availability through node failures.")
    parser.add_argument("--observations", required=True, type=Path)
    parser.add_argument("--events", required=True, type=Path)
    parser.add_argument("--output-directory", required=True, type=Path)
    args = parser.parse_args()
    observations = read_csv(args.observations)
    events = read_csv(args.events)
    args.output_directory.mkdir(parents=True, exist_ok=True)
    write_report(observations, events, args.output_directory)
    print(f"Generated fault-tolerance.html and fault-tolerance.svg in {args.output_directory}")


if __name__ == "__main__":
    main()
