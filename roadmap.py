"""Generate a dependency-free SVG roadmap for the Kafka learning guide."""

from html import escape
from pathlib import Path
import argparse


STEPS = [
    ("01", "Run Kafka locally", "Start a broker; verify it with the quickstart.", "A working local broker"),
    ("02", "Learn the core model", "Topics, partitions, offsets, brokers, groups.", "Explain keys and parallelism"),
    ("03", "Practice with the CLI", "Create topics; produce, consume, inspect.", "Understand offsets"),
    ("04", "Use Python clients", "Build a producer and consumer with confluent-kafka.", "Send and read keyed events"),
    ("05", "Make processing reliable", "Retries, commits, rebalances, idempotency.", "Describe crash recovery"),
    ("06", "Explore stream processing", "State, windows, joins, and ecosystem options.", "Build a small aggregation"),
    ("07", "Ship a capstone", "Create a tested, observable order-event pipeline.", "Explain its failure behavior"),
]


def build_svg() -> str:
    width = 1100
    card_x = 192
    card_width = 830
    card_height = 128
    card_gap = 24
    first_y = 150
    height = first_y + len(STEPS) * (card_height + card_gap) + 32

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" role="img" aria-labelledby="title description">',
        "<title id=\"title\">Kafka learning roadmap with Python</title>",
        "<desc id=\"description\">Seven steps from running Kafka locally to delivering a reliable Python event pipeline.</desc>",
        "<defs><linearGradient id=\"background\" x1=\"0\" y1=\"0\" x2=\"1\" y2=\"1\">"
        '<stop offset="0" stop-color="#f6f8ff"/><stop offset="1" stop-color="#edf7f6"/>'
        "</linearGradient></defs>",
        f'<rect width="{width}" height="{height}" rx="28" fill="url(#background)"/>',
        '<text x="64" y="66" fill="#172554" font-family="Arial, sans-serif" font-size="32" font-weight="700">Kafka + Python</text>',
        '<text x="66" y="98" fill="#475569" font-family="Arial, sans-serif" font-size="16">A practical path from first broker to reliable event-driven project</text>',
        f'<line x1="112" y1="{first_y + 34}" x2="112" y2="{first_y + (len(STEPS) - 1) * (card_height + card_gap) + 34}" stroke="#94a3b8" stroke-width="4"/>',
    ]

    for index, (number, title, detail, checkpoint) in enumerate(STEPS):
        y = first_y + index * (card_height + card_gap)
        center_y = y + 34
        parts.extend([
            f'<path d="M112 {center_y} H{card_x - 12}" stroke="#64748b" stroke-width="3" fill="none"/>',
            f'<circle cx="112" cy="{center_y}" r="27" fill="#0f766e" stroke="#ffffff" stroke-width="5"/>',
            f'<text x="112" y="{center_y + 6}" text-anchor="middle" fill="#ffffff" font-family="Arial, sans-serif" font-size="16" font-weight="700">{number}</text>',
            f'<rect x="{card_x}" y="{y}" width="{card_width}" height="{card_height}" rx="18" fill="#ffffff" stroke="#cbd5e1" stroke-width="1.5"/>',
            f'<text x="{card_x + 26}" y="{y + 40}" fill="#0f172a" font-family="Arial, sans-serif" font-size="21" font-weight="700">{escape(title)}</text>',
            f'<text x="{card_x + 26}" y="{y + 70}" fill="#475569" font-family="Arial, sans-serif" font-size="15">{escape(detail)}</text>',
            f'<text x="{card_x + 26}" y="{y + 103}" fill="#0f766e" font-family="Arial, sans-serif" font-size="14" font-weight="700">CHECKPOINT</text>',
            f'<text x="{card_x + 145}" y="{y + 103}" fill="#334155" font-family="Arial, sans-serif" font-size="14">{escape(checkpoint)}</text>',
        ])

    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "output",
        nargs="?",
        type=Path,
        default=Path(__file__).with_name("roadmap.svg"),
        help="SVG output path (default: roadmap.svg beside this script)",
    )
    args = parser.parse_args()
    args.output.write_text(build_svg(), encoding="utf-8")
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
