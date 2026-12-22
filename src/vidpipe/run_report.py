"""Turn what the pipeline stored about one run into stage timings, checks and a Markdown record.

Pure functions with no database or Kafka imports; scripts/run_report.py does the reading and writing.
Nothing is estimated: a time that was not stored stays None.
"""

# Stages whose start and success are both written to processing_runs by the worker or ingest.
TRACKED_STAGES = ("download", "audio", "frames", "summary")
# Stages recorded only once, when the output is built: their processing_runs start equals the finish.
FINISH_ONLY_STAGES = ("chunks", "timeline")
STAGE_ORDER = ("download", "audio", "frames", "vision", "chunks", "embed", "timeline", "summary", "total")


def _timing(stage, basis, *, model="", status=None, started_at=None, finished_at=None, note=None):
    elapsed = None
    if started_at is not None and finished_at is not None:
        elapsed = (finished_at - started_at).total_seconds()
    return dict(stage=stage, model=model, basis=basis, status=status, started_at=started_at,
                finished_at=finished_at, elapsed_s=elapsed, note=note)


def _tracked(stage, row):
    if row is None:
        return _timing(stage, "unavailable", note="no processing_runs row for this run")
    if row["finished_at"] is None:
        return _timing(stage, "unavailable", status=row["status"], started_at=row["started_at"],
                       note="started, no finish recorded")
    note = None
    if (row["attempts"] or 0) > 1:
        note = f"{row['attempts']} attempts: spans retries or a replay, from the first start"
    # A 'failed' row that never had a 'started' has no real start time.
    if not row["attempts"]:
        return _timing(stage, "finish_only", status=row["status"], finished_at=row["finished_at"])
    return _timing(stage, "tracked", status=row["status"], started_at=row["started_at"],
                   finished_at=row["finished_at"], note=note)


def build_timings(runs, facts):
    """Stage timings of one run.

    runs: the processing_runs rows of that run. facts: see build_checks (uses keyframe_count,
    frames_described and embeddings)."""
    by_stage = {r["stage"]: r for r in runs}
    timings = [_tracked(s, by_stage.get(s)) for s in TRACKED_STAGES]

    for stage in FINISH_ONLY_STAGES:
        row = by_stage.get(stage)
        if row is None or row["finished_at"] is None:
            timings.append(_timing(stage, "unavailable", note="no processing_runs row for this run"))
        else:
            timings.append(_timing(stage, "finish_only", status=row["status"],
                                   finished_at=row["finished_at"]))

    def succeeded_at(stage):
        row = by_stage.get(stage)
        return row["finished_at"] if row and row["status"] == "succeeded" else None

    # Vision has no row of its own: bound it by the frame extractor and the first builder to finish.
    frames_done = succeeded_at("frames")
    builder_done = min(filter(None, map(succeeded_at, FINISH_ONLY_STAGES)), default=None)
    complete = bool(facts["keyframe_count"]) and (
        facts["frames_described"] + facts.get("frames_failed", 0) >= facts["keyframe_count"])
    if complete and frames_done and builder_done and builder_done >= frames_done:
        timings.append(_timing(
            "vision", "window", started_at=frames_done, finished_at=builder_done,
            note="upper bound: frames finished to first builder finished; builders also wait for audio"))
    else:
        timings.append(_timing("vision", "unavailable", note="needs all frames described, and the "
                               "frames and a builder row in this run"))

    # Vectors carry created_at. Ones made before this run started belong to an earlier run.
    run_start = min((r["started_at"] for r in runs), default=None)
    chunks_done = succeeded_at("chunks")
    for e in facts["embeddings"]:
        last = e["last_created_at"]
        if run_start is None or last < run_start:
            timings.append(_timing("embed", "unavailable", model=e["model"],
                                   note="vectors are older than this run"))
        elif chunks_done and last >= chunks_done:
            timings.append(_timing(
                "embed", "window", model=e["model"], started_at=chunks_done, finished_at=last,
                note="chunks built to last vector; includes any idle time before a replay"))
        else:
            timings.append(_timing("embed", "finish_only", model=e["model"], finished_at=last))
    if not facts["embeddings"]:
        timings.append(_timing("embed", "unavailable", note="no vectors stored"))

    finishes = [t["finished_at"] for t in timings if t["finished_at"] is not None]
    download = by_stage.get("download")
    if download and download["attempts"] and finishes:
        timings.append(_timing(
            "total", "window", started_at=download["started_at"], finished_at=max(finishes),
            note="ingest start to the latest recorded finish; includes waiting and pauses"))
    else:
        timings.append(_timing("total", "unavailable", note="no ingest start in this run"))

    return sorted(timings, key=lambda t: (STAGE_ORDER.index(t["stage"]), t["model"]))


def build_checks(runs, facts):
    """(group, name, passed, detail) for what the database can show.

    facts: duration_s, keyframe_count, frames_described, audio_expected, audio_segments, chunks,
    embeddings ([{model, count, last_created_at}]), has_timeline, summary_model (or None)."""
    checks = []

    def add(group, name, passed, detail):
        checks.append((group, name, bool(passed), detail))

    failed = sorted({r["stage"] for r in runs if r["status"] == "failed"})
    unfinished = sorted({r["stage"] for r in runs if r["status"] == "started"})
    add("search", "no failed or unfinished stage in this run", runs and not failed and not unfinished,
        f"failed: {', '.join(failed) or 'none'}; unfinished: {', '.join(unfinished) or 'none'}"
        if runs else "no processing_runs rows")
    add("search", "video registered with a duration", facts["duration_s"] is not None,
        f"{facts['duration_s']} s")
    add("search", "audio finished and stored",
        facts["audio_expected"] is not None and facts["audio_segments"] == facts["audio_expected"],
        f"{facts['audio_segments']} of {facts['audio_expected']} segments")
    add("search", "every keyframe described",
        facts["keyframe_count"] and facts["frames_described"] == facts["keyframe_count"],
        f"{facts['frames_described']} of {facts['keyframe_count']}, {facts.get('frames_failed', 0)} failed")
    add("search", "chunks built", facts["chunks"] > 0, f"{facts['chunks']} chunks")
    if not facts["embeddings"]:
        add("search", "every chunk embedded", False, "no vectors stored")
    for e in facts["embeddings"]:
        add("search", f"every chunk embedded ({e['model']})",
            facts["chunks"] and e["count"] == facts["chunks"], f"{e['count']} of {facts['chunks']}")
    add("summary", "transcript stored", facts["has_timeline"],
        "video_timelines row" if facts["has_timeline"] else "no video_timelines row")
    add("summary", "summary stored", facts["summary_model"],
        facts["summary_model"] or "no video_summaries row")
    return checks


GROUPS = (("search", "Ingest to semantic search"), ("summary", "Transcript and summary"))
MANUAL_CHECKS = (
    "`pipeline.errors` has no messages for this run (Kafka UI)",
    "`pytest` from `local/` passes with no database test skipped",
    "`scripts/search.py` returns sensible timestamped chunks for this video",
)


def format_duration(seconds):
    if seconds is None:
        return "-"
    if seconds < 60:
        return f"{seconds:.1f} s"
    minutes, secs = divmod(int(round(seconds)), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours} h {minutes:02d} min {secs:02d} s" if hours else f"{minutes} min {secs:02d} s"


def _stamp(value):
    return value.strftime("%Y-%m-%d %H:%M:%S %Z").strip() if value else "-"


def _cell(value):
    return str(value).replace("|", "\\|").replace("\n", " ")


def render(video_id, run_id, title, runs, facts, generated_at):
    checks = build_checks(runs, facts)
    lines = [
        f"# Run record: {_cell(title or video_id)}", "",
        f"- video_id: `{video_id}`",
        f"- run_id: `{run_id}`",
        f"- video length: {format_duration(facts['duration_s'])}",
        f"- generated: {_stamp(generated_at)}",
        "", "## Database checks",
    ]
    for key, heading in GROUPS:
        group = [c for c in checks if c[0] == key]
        verdict = "passed" if all(c[2] for c in group) else "not passed"
        lines += ["", f"### {heading}: {verdict}", "", "| Check | Result | Detail |", "|---|---|---|"]
        lines += [f"| {_cell(n)} | {'pass' if ok else 'FAIL'} | {_cell(d)} |" for _, n, ok, d in group]
    lines += ["", "## Check by hand", "", "These are not covered by the verdicts above.", ""]
    lines += [f"- [ ] {c}" for c in MANUAL_CHECKS]
    lines += ["", "## Timings", "",
              "Clock time, not processing time. Stages overlap, so do not add them up.", "",
              "| Stage | Basis | Started | Finished | Elapsed | Note |", "|---|---|---|---|---|---|"]
    for t in build_timings(runs, facts):
        stage = f"{t['stage']} ({t['model']})" if t["model"] else t["stage"]
        lines.append(
            f"| {_cell(stage)} | {t['basis']} | {_stamp(t['started_at'])} | {_stamp(t['finished_at'])} "
            f"| {format_duration(t['elapsed_s'])} | {_cell(t['note'] or '')} |")
    return "\n".join(lines) + "\n"
