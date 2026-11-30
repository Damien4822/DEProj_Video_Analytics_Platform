from datetime import datetime, timedelta, timezone

from vidpipe.run_report import build_checks, build_timings, format_duration, render

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def at(minutes):
    return T0 + timedelta(minutes=minutes)


def run(stage, start, end, status="succeeded", attempts=1):
    return {"stage": stage, "status": status, "attempts": attempts, "error": None,
            "started_at": at(start), "finished_at": None if end is None else at(end)}


RUNS = [run("download", 0, 1), run("audio", 1, 11), run("frames", 1, 5),
        run("chunks", 60, 60, attempts=0)]


def facts(**overrides):
    base = dict(duration_s=600.0, keyframe_count=10, frames_described=10, audio_expected=3,
                audio_segments=3, chunks=4, has_timeline=False, summary_model=None,
                embeddings=[{"model": "m", "count": 4, "last_created_at": at(62)}])
    return {**base, **overrides}


def by_stage(runs, f):
    return {t["stage"]: t for t in build_timings(runs, f)}


def test_tracked_stage_has_elapsed_time_and_a_builder_only_a_finish():
    t = by_stage(RUNS, facts())
    assert (t["audio"]["basis"], t["audio"]["elapsed_s"]) == ("tracked", 600)
    assert (t["chunks"]["basis"], t["chunks"]["started_at"], t["chunks"]["elapsed_s"]) == (
        "finish_only", None, None)


def test_vision_embed_and_total_are_windows():
    t = by_stage(RUNS, facts())
    assert (t["vision"]["basis"], t["vision"]["elapsed_s"]) == ("window", 55 * 60)
    assert (t["embed"]["basis"], t["embed"]["elapsed_s"]) == ("window", 120)
    assert (t["total"]["basis"], t["total"]["elapsed_s"]) == ("window", 62 * 60)


def test_missing_data_is_unavailable_not_estimated():
    t = by_stage([], facts(embeddings=[]))
    assert all(x["basis"] == "unavailable" and x["elapsed_s"] is None for x in t.values())


def test_vision_is_unavailable_while_frames_are_missing():
    assert by_stage(RUNS, facts(frames_described=9))["vision"]["basis"] == "unavailable"


def test_vectors_from_an_earlier_run_are_not_timed():
    old = [{"model": "m", "count": 4, "last_created_at": at(-5)}]
    assert by_stage(RUNS, facts(embeddings=old))["embed"]["basis"] == "unavailable"


def test_each_embedding_model_is_timed_and_checked_separately():
    two = [{"model": "a", "count": 4, "last_created_at": at(62)},
           {"model": "b", "count": 2, "last_created_at": at(70)}]
    assert [t["model"] for t in build_timings(RUNS, facts(embeddings=two))
            if t["stage"] == "embed"] == ["a", "b"]
    results = {name: ok for _, name, ok, _ in build_checks(RUNS, facts(embeddings=two))}
    assert results["every chunk embedded (a)"] and not results["every chunk embedded (b)"]


def test_retries_are_noted_and_an_unfinished_stage_has_no_elapsed_time():
    t = by_stage([run("audio", 0, 9, attempts=2), run("frames", 0, None, status="started")], facts())
    assert "2 attempts" in t["audio"]["note"]
    assert (t["frames"]["basis"], t["frames"]["elapsed_s"]) == ("unavailable", None)


def test_search_path_can_pass_while_transcript_and_summary_do_not():
    text = render("v", "r", "Talk | part 1", RUNS, facts(), at(90))
    assert "### Ingest to semantic search: passed" in text
    assert "### Transcript and summary: not passed" in text
    assert "Talk \\| part 1" in text


def test_a_failed_stage_fails_the_run():
    text = render("v", "r", None, RUNS + [run("vision", 6, 6, status="failed", attempts=0)],
                  facts(), at(90))
    assert "### Ingest to semantic search: not passed" in text


def test_format_duration():
    assert [format_duration(s) for s in (None, 5, 125, 3725)] == [
        "-", "5.0 s", "2 min 05 s", "1 h 02 min 05 s"]
