"""Events that could not be sent, re-extracted keyframes, and frames that fail for good.

Needs the local Postgres (docker compose up) with 008 and 009 applied; skipped otherwise. Kafka is faked."""
import uuid

import pytest

psycopg = pytest.importorskip("psycopg")
pytest.importorskip("confluent_kafka")

from services.chunk_builder import worker as chunk_builder  # noqa: E402
from services.timeline_builder import worker as timeline_builder  # noqa: E402
from vidpipe import db, kafka  # noqa: E402
from vidpipe.schemas import AudioDone, FrameDescribed, FrameExtracted, Topics  # noqa: E402

RUN = str(uuid.uuid4())


@pytest.fixture
def conn():
    try:
        with db.connect() as c:
            c.execute("SELECT 1 FROM output_events LIMIT 1")
            c.execute("SELECT 1 FROM mart_video_processing LIMIT 1")
    except psycopg.Error as e:
        pytest.skip(f"postgres with 008 and 009 applied not available: {e}")
    with db.connect() as c:
        yield c


@pytest.fixture
def video_id(conn):
    """A complete 10 s video: two described keyframes and one sentence."""
    vid = str(uuid.uuid4())
    db.upsert_video(conn, vid, duration_s=10.0, audio_segment_count=1, filename="v.mp4")
    db.replace_audio_segments(
        conn, vid, [{"segment_idx": 0, "start_s": 0.0, "end_s": 2.0, "text": "hello"}], "small")
    db.set_keyframes(conn, vid, [(0, 0.0), (1, 4.0)])
    describe(conn, vid, 0, 0.0)
    describe(conn, vid, 1, 4.0)
    conn.commit()
    yield vid
    conn.rollback()
    conn.execute("DELETE FROM videos WHERE video_id = %s", (vid,))
    conn.commit()


def describe(conn, vid, idx, start_s, objects=()):
    db.replace_visual_frame(conn, vid, idx, start_s, f"s3://b/{idx}", f"cap {idx}", "m", list(objects), [])


def frames(conn, vid):
    return [(r["frame_idx"], r["start_s"]) for r in conn.execute(
        "SELECT frame_idx, start_s FROM visual_segments WHERE video_id = %s ORDER BY frame_idx", (vid,))]


def consume(monkeypatch, main, topic, message, deliveries=1, broken_sends=0):
    """Run a worker's main() on copies of one message; the first sends fail. Returns the topics sent to."""
    sent, state = [], {"polls": 0, "broken": broken_sends}

    class Incoming:
        def error(self): return None
        def value(self): return message.model_dump_json().encode()
        def key(self): return b"k"
        def topic(self): return topic

    class Consumer:
        def subscribe(self, topics): pass
        def commit(self, **kwargs): pass
        def close(self): pass

        def poll(self, timeout):
            state["polls"] += 1
            if state["polls"] > deliveries:
                raise KeyboardInterrupt
            return Incoming()

    def publish_many(producer, out_topic, messages):
        if out_topic != Topics.PIPELINE_ERRORS and state["broken"]:
            state["broken"] -= 1
            raise RuntimeError("could not deliver")
        sent.extend((out_topic, m) for m in messages)

    monkeypatch.setattr(kafka, "make_consumer", lambda group_id: Consumer())
    monkeypatch.setattr(kafka, "make_producer", lambda: None)
    monkeypatch.setattr(kafka, "publish_many", publish_many)
    monkeypatch.setattr(kafka.time, "sleep", lambda s: None)
    with pytest.raises(KeyboardInterrupt):
        main()
    return sent


def audio_done(vid):
    return AudioDone(video_id=vid, run_id=RUN, duration_s=10.0, segment_count=1, asr_model="small")


@pytest.fixture(params=["chunks", "timeline"])
def builder(request, monkeypatch):
    monkeypatch.setattr(timeline_builder.storage, "put_bytes", lambda data, key, ctype: f"s3://b/{key}")
    return {"chunks": (chunk_builder.main, Topics.CHUNK_READY),
            "timeline": (timeline_builder.main, Topics.TIMELINE_READY)}[request.param]


def test_events_are_sent_by_the_retry_when_the_first_send_fails(conn, video_id, monkeypatch, builder):
    main, out_topic = builder
    sent = consume(monkeypatch, main, Topics.AUDIO_DONE, audio_done(video_id), broken_sends=1)
    assert [t for t, _ in sent] == [out_topic]


def test_events_are_sent_by_a_later_message_when_every_attempt_failed(conn, video_id, monkeypatch, builder):
    main, out_topic = builder
    sent = consume(monkeypatch, main, Topics.AUDIO_DONE, audio_done(video_id), deliveries=2, broken_sends=2)
    assert [t for t, _ in sent] == [Topics.PIPELINE_ERRORS, out_topic]


def test_events_are_not_repeated_once_sent(conn, video_id, monkeypatch, builder):
    main, out_topic = builder
    sent = consume(monkeypatch, main, Topics.AUDIO_DONE, audio_done(video_id), deliveries=3)
    assert [t for t, _ in sent] == [out_topic]


def test_events_of_newer_content_stay_owed(conn, video_id):
    db.owe_events(conn, video_id, "timeline", "old")
    db.owe_events(conn, video_id, "timeline", "new")
    db.mark_events_sent(conn, video_id, "timeline", "old")
    assert db.events_owed(conn, video_id, "timeline")
    db.mark_events_sent(conn, video_id, "timeline", "new")
    assert not db.events_owed(conn, video_id, "timeline")


def test_fewer_keyframes_on_a_rerun_drop_the_old_descriptions(conn, video_id):
    db.set_keyframes(conn, video_id, [(0, 0.0), (1, 7.0)])      # frame 1 is another moment now
    assert frames(conn, video_id) == [(0, 0.0)]
    assert not db.is_complete(db.get_progress(conn, video_id))


def test_the_same_keyframes_again_keep_every_description(conn, video_id):
    db.set_keyframes(conn, video_id, [(0, 0.0), (1, 4.0)])
    assert frames(conn, video_id) == [(0, 0.0), (1, 4.0)]
    assert db.is_complete(db.get_progress(conn, video_id))


def test_messages_of_an_earlier_extraction_are_recognised(conn, video_id):
    assert db.is_current_frame_set(conn, video_id, 2)
    assert not db.is_current_frame_set(conn, video_id, 3001)


def test_a_frame_that_fails_for_good_does_not_hold_the_video_back(conn, video_id, monkeypatch):
    pytest.importorskip("cv2")
    from services.vision_worker import worker as vision

    conn.execute("DELETE FROM visual_segments WHERE video_id = %s AND frame_idx = 1", (video_id,))
    conn.commit()
    assert not db.is_complete(db.get_progress(conn, video_id))

    def broken(*args):
        raise ValueError("bad frame")

    monkeypatch.setattr(vision.storage, "download_file", broken)
    message = FrameExtracted(video_id=video_id, run_id=RUN, frame_idx=1, start_s=4.0, frame_uri="s3://b/1",
                             frame_count=2, width=10, height=10)
    sent = consume(monkeypatch, vision.main, Topics.FRAME_EXTRACTED, message)
    assert [t for t, _ in sent] == [Topics.PIPELINE_ERRORS, Topics.FRAME_DESCRIBED]
    assert isinstance(sent[1][1], FrameDescribed) and sent[1][1].failed

    progress = db.get_progress(conn, video_id)
    assert (progress["frames_described"], progress["frames_failed"]) == (1, 1)
    assert db.is_complete(progress)


def test_a_failure_never_replaces_a_description_but_a_description_replaces_a_failure(conn, video_id):
    db.record_frame_failure(conn, video_id, 1, 4.0, "s3://b/1", "m", "boom")
    assert db.get_progress(conn, video_id)["frames_failed"] == 0
    db.set_keyframes(conn, video_id, [(0, 0.0), (1, 4.0), (2, 8.0)])
    db.record_frame_failure(conn, video_id, 2, 8.0, "s3://b/2", "m", "boom")
    assert db.get_progress(conn, video_id)["frames_failed"] == 1
    describe(conn, video_id, 2, 8.0)
    progress = db.get_progress(conn, video_id)
    assert (progress["frames_described"], progress["frames_failed"]) == (3, 0)


@pytest.mark.parametrize("described, failed, complete", [
    (100, 0, True), (99, 1, True), (95, 5, True), (94, 6, False), (0, 100, False), (98, 1, False)])
def test_many_failed_frames_hold_the_video_back(described, failed, complete):
    assert db.is_complete(dict(duration_s=1.0, audio_segment_count=0, keyframe_count=100,
                               frames_described=described, frames_failed=failed)) is complete


def test_marts_report_cost_and_screen_time(conn, video_id):
    from datetime import datetime, timedelta, timezone

    person = {"label": "Person", "bbox": [0, 0, 5, 5]}
    describe(conn, video_id, 1, 4.0, [person, person])         # two people in one frame count once
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    db.save_stage_timings(conn, video_id, RUN, [dict(
        stage="total", model="", basis="window", status=None, started_at=start,
        finished_at=start + timedelta(seconds=30), elapsed_s=30.0, note=None)])
    row = conn.execute("SELECT * FROM mart_video_processing WHERE video_id = %s", (video_id,)).fetchone()
    assert row["elapsed_s_per_video_min"] == pytest.approx(180)   # 30 s for a 10 s video
    assert row["keyframes_per_video_min"] == pytest.approx(12)
    row = conn.execute("SELECT * FROM mart_object_screen_time WHERE video_id = %s", (video_id,)).fetchone()
    assert (row["label"], row["keyframes"], row["screen_time_s"]) == ("person", 1, 6.0)
    assert row["share_of_video"] == pytest.approx(0.6)
