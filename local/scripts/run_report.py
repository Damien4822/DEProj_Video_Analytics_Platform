"""Record one pipeline run: check what was stored, save the stage timings, write a Markdown report.

    python scripts/run_report.py <video_id>
    python scripts/run_report.py <video_id> --run <run_id>   # an older run (default: latest ingest)
    python scripts/run_report.py <video_id> --no-save        # do not write to stage_timings

Run from the local/ folder. It reads the pipeline's tables and writes only to stage_timings
(sql/007; on an existing database run scripts/apply_sql.py once) and to local/runs/.
"""
import argparse
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from vidpipe import db
from vidpipe.run_report import build_timings, render

RUNS_DIR = Path(__file__).resolve().parents[1] / "runs"


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("video_id", type=lambda v: str(uuid.UUID(v)))
    parser.add_argument("--run", type=lambda v: str(uuid.UUID(v)), help="run_id to report")
    parser.add_argument("--no-save", action="store_true", help="do not write to stage_timings")
    args = parser.parse_args()

    with db.connect() as conn:
        facts = db.get_run_facts(conn, args.video_id)
        if facts is None:
            sys.exit(f"unknown video_id {args.video_id}")
        all_runs = db.get_runs(conn, args.video_id)

    run_ids = list(dict.fromkeys(r["run_id"] for r in all_runs))   # oldest first
    if not run_ids:
        sys.exit("no processing_runs rows for this video: there is no run to report")
    ingests = [r["run_id"] for r in all_runs if r["stage"] == "download"]
    run_id = args.run or (ingests or run_ids)[-1]
    if run_id not in run_ids:
        sys.exit(f"no run {run_id} for this video; runs: {', '.join(run_ids)}")
    if len(run_ids) > 1:
        print(f"{len(run_ids)} runs for this video: {', '.join(run_ids)} (reporting {run_id})",
              file=sys.stderr)
    runs = [r for r in all_runs if r["run_id"] == run_id]

    now = datetime.now(timezone.utc)
    report = render(args.video_id, run_id, facts["title"], runs, facts, now)
    RUNS_DIR.mkdir(exist_ok=True)
    path = RUNS_DIR / f"{args.video_id}_{run_id[:8]}.md"
    path.write_text(report, encoding="utf-8")
    print(report)
    print(f"report written to {path}", file=sys.stderr)

    if not args.no_save:
        try:
            with db.connect() as conn:
                db.save_stage_timings(conn, args.video_id, run_id, build_timings(runs, facts))
        except psycopg.errors.UndefinedTable:
            sys.exit("table stage_timings is missing: run `python scripts/apply_sql.py` once")
        print("timings saved to stage_timings", file=sys.stderr)


if __name__ == "__main__":
    main()
