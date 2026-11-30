"""Command-line entry point."""

from __future__ import annotations

import argparse
import sys
from datetime import datetime
from pathlib import Path

from . import __version__
from .checks import Thresholds, run_checks
from .models import Severity
from .report import to_console, to_html, to_json, to_markdown

RENDERERS = {"md": to_markdown, "html": to_html, "json": to_json}

EXIT_OK, EXIT_FINDINGS, EXIT_ERROR = 0, 1, 2


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="kafka-health-check",
        description="Read-only health check for Apache Kafka clusters. Produces Markdown, "
        "HTML and JSON reports with prioritized findings and recommendations.",
    )
    p.add_argument("-b", "--bootstrap-servers", required=True,
                   help="Comma-separated broker list, e.g. kafka1:9092,kafka2:9092")
    p.add_argument("-c", "--command-config",
                   help="Client properties file using librdkafka names "
                        "(security.protocol, sasl.mechanism, sasl.username, ssl.ca.location, ...)")
    p.add_argument("-o", "--output-dir", default="reports", help="Where reports are written")
    p.add_argument("-f", "--format", default="md,html,json",
                   help="Comma-separated report formats: md, html, json (default: all)")
    p.add_argument("--timeout", type=float, default=15.0, help="Request timeout in seconds")
    p.add_argument("--lag-warning", type=int, default=Thresholds.lag_warning,
                   help="Consumer group lag that triggers a warning")
    p.add_argument("--lag-critical", type=int, default=Thresholds.lag_critical,
                   help="Consumer group lag that triggers a critical finding")
    p.add_argument("--leader-skew-pct", type=float, default=Thresholds.leader_skew_pct,
                   help="Allowed deviation from the average leader count per broker, in %%")
    p.add_argument("--skip-consumer-groups", action="store_true",
                   help="Do not collect consumer group offsets (faster on very large clusters)")
    p.add_argument("--fail-on", choices=["critical", "warning", "never"], default="critical",
                   help="Exit with code 1 when findings of this severity or worse exist "
                        "(useful in cron jobs and CI)")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    formats = [f.strip().lower() for f in args.format.split(",") if f.strip()]
    unknown = set(formats) - set(RENDERERS)
    if unknown:
        print(f"error: unknown format(s): {', '.join(sorted(unknown))}", file=sys.stderr)
        return EXIT_ERROR

    # Imported here so --help works even before confluent-kafka is installed.
    from confluent_kafka import KafkaException

    from .collector import collect, parse_properties

    conf = {"bootstrap.servers": args.bootstrap_servers}
    if args.command_config:
        conf.update(parse_properties(args.command_config))
        conf["bootstrap.servers"] = args.bootstrap_servers

    try:
        snapshot = collect(conf, timeout=args.timeout, include_groups=not args.skip_consumer_groups)
    except KafkaException as exc:
        print(f"error: could not read cluster metadata: {exc}", file=sys.stderr)
        return EXIT_ERROR

    thresholds = Thresholds(args.lag_warning, args.lag_critical, args.leader_skew_pct)
    findings = run_checks(snapshot, thresholds)

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    written = []
    for fmt in formats:
        path = out_dir / f"kafka-health-{stamp}.{fmt}"
        path.write_text(RENDERERS[fmt](snapshot, findings), encoding="utf-8")
        written.append(path)

    print(to_console(snapshot, findings))
    print()
    for path in written:
        print(f"  report: {path}")

    severities = {f.severity for f in findings}
    if args.fail_on == "critical" and Severity.CRITICAL in severities:
        return EXIT_FINDINGS
    if args.fail_on == "warning" and severities & {Severity.CRITICAL, Severity.WARNING}:
        return EXIT_FINDINGS
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
