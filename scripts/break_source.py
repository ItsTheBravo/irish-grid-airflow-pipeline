"""Break days on purpose, or fix them again. The extract step reads the list this writes and spoils those days.

    python scripts/break_source.py --incomplete 2026-11-14 --wrong 2026-11-15
    python scripts/break_source.py --fix
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from irish_grid_pipeline.config import broken_days_file  # noqa: E402


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Break days on purpose, or fix them again.")
    parser.add_argument("--incomplete", metavar="DAY", action="append", default=[], help="keep only the first 6 of 48 half-hours")
    parser.add_argument("--wrong", metavar="DAY", action="append", default=[], help="wind reads -145 MW at noon")
    parser.add_argument("--fix", action="store_true", help="give the extract step clean data again")
    args = parser.parse_args(argv)
    broken = {day: "incomplete" for day in args.incomplete} | {day: "wrong" for day in args.wrong}
    if args.fix == bool(broken):
        parser.error("use either --fix, or --incomplete and --wrong with dates")

    path = broken_days_file()
    if args.fix:
        path.unlink(missing_ok=True)
        print("The source is fixed: every day will be read as it was saved.")
        return
    for day in broken:
        dt.date.fromisoformat(day)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(broken, indent=2) + "\n", encoding="utf-8")
    print("Broken on purpose:", ", ".join(f"{day} ({how})" for day, how in broken.items()))


if __name__ == "__main__":
    main()
