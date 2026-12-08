"""Unit tests for the Buffer queue filler. HTTP is scripted; nothing is sent."""

from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import push_to_buffer as push  # noqa: E402
from push_to_buffer import (  # noqa: E402
    COLUMNS,
    Settings,
    classify,
    count_pushed_today,
    format_due_at,
    format_post,
    iter_slot_times,
    load_settings,
    main,
    missing_secret_names,
    push_budget,
    read_queue,
    validate_row,
    weighted_length,
    write_queue,
)

FIXTURE = ROOT / "tests" / "fixtures" / "queue_examples.csv"
NOW = datetime(2026, 12, 8, 12, 30, tzinfo=timezone.utc)  # 7:30am EST


def sample_row(**overrides) -> dict[str, str]:
    row = {
        "video_url": "https://www.youtube.com/watch?v=FAKEVIDEOID0001",
        "video_id": "FAKEVIDEOID0001",
        "artist": "Example Artist",
        "song": "Fake Song Title",
        "credit_handle": "examplelabel",
        "caption": "the chorus hits and then nothing happens",
        "status": "queued",
        "sent_at": "",
        "post_url": "",
    }
    row.update(overrides)
    return row


def settings(**overrides) -> Settings:
    values = dict(
        posts_per_day=3,
        post_times=("09:00", "14:00", "20:00"),
        timezone="America/New_York",
        queue_limit=10,
        min_lead=timedelta(minutes=15),
        horizon_days=120,
    )
    values.update(overrides)
    return Settings(**values)


class ScriptedSession:
    """Stand-in for requests.Session. Records every GraphQL call."""

    def __init__(self) -> None:
        self.calls: list[dict] = []
        self.channel = {
            "id": "channel-test",
            "name": "example",
            "service": "twitter",
            "organizationId": "org-test",
            "isLocked": False,
            "isDisconnected": False,
        }
        self.scheduled: list[dict] = []
        self.sent: list[dict] = []
        self.fail_create_message: str | None = None
        self.http_error: tuple[int, dict] | None = None
        self.pages: dict[str, list[list[dict]]] | None = None

    def post(self, url, headers=None, json=None, timeout=None):
        assert url == push.API_URL
        assert headers["Authorization"] == "Bearer test-key"
        assert timeout == 30
        self.calls.append(json)
        if self.http_error:
            status, payload = self.http_error
            return FakeResponse(status, payload)
        query = json["query"]
        if "createPost" in query:
            if self.fail_create_message:
                return FakeResponse(
                    200,
                    {
                        "data": {
                            "createPost": {
                                "__typename": "LimitReachedError",
                                "message": self.fail_create_message,
                            }
                        }
                    },
                )
            due_at = json["variables"]["input"]["dueAt"]
            return FakeResponse(
                200,
                {
                    "data": {
                        "createPost": {
                            "__typename": "PostActionSuccess",
                            "post": {
                                "id": "post-created",
                                "dueAt": due_at,
                                "status": "scheduled",
                                "externalLink": None,
                            },
                        }
                    }
                },
            )
        if "posts(" in query:
            status_filter = json["variables"]["status"][0]
            after = json["variables"].get("after")
            if self.pages and status_filter in self.pages:
                chunks = self.pages[status_filter]
                index = 0 if not after else int(after)
                nodes = chunks[index]
                has_next = index + 1 < len(chunks)
                cursor = str(index + 1) if has_next else None
            else:
                nodes = self.scheduled if status_filter == "scheduled" else self.sent
                has_next = False
                cursor = None
            return FakeResponse(
                200,
                {
                    "data": {
                        "posts": {
                            "edges": [{"node": node} for node in nodes],
                            "pageInfo": {"hasNextPage": has_next, "endCursor": cursor},
                        }
                    }
                },
            )
        if "channel(" in query:
            return FakeResponse(200, {"data": {"channel": self.channel}})
        raise AssertionError(f"unexpected query: {query}")


class FakeResponse:
    def __init__(self, status_code: int, payload: dict, headers: dict | None = None):
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}
        self.text = json.dumps(payload)

    def json(self):
        return self._payload


def write_rows(path: Path, rows: list[dict[str, str]]) -> None:
    write_queue(str(path), rows)


def run_main(rows, session, argv=None, env=None, now=NOW, active=None):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "queue.csv"
        write_rows(path, rows)
        stdout = io.StringIO()
        stderr = io.StringIO()
        arguments = ["--queue", str(path), *(argv or [])]
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = main(
                argv=arguments,
                env=env
                or {
                    "BUFFER_API_KEY": "test-key",
                    "BUFFER_CHANNEL_ID": "channel-test",
                },
                session=session,
                settings=active or settings(),
                now=now,
            )
        return code, stdout.getvalue(), stderr.getvalue(), read_queue(str(path))


class TestCsv(unittest.TestCase):
    def test_queue_file_is_header_only(self):
        text = (ROOT / "queue.csv").read_text(encoding="utf-8")
        self.assertEqual(
            text,
            "video_url,video_id,artist,song,credit_handle,caption,status,sent_at,post_url\n",
        )
        self.assertEqual(read_queue(str(ROOT / "queue.csv")), [])

    def test_fixture_has_two_fake_rows(self):
        rows = read_queue(str(FIXTURE))
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["video_id"], "FAKEVIDEOID0001")
        self.assertEqual(rows[1]["video_id"], "FAKEVIDEOID0002")
        self.assertTrue(all(row["status"] == "queued" for row in rows))
        self.assertTrue(all("FAKE" in row["video_id"] for row in rows))
        self.assertNotEqual(rows[0]["video_url"], rows[1]["video_url"])
        for row in rows:
            self.assertIsNone(validate_row(row))

    def test_roundtrip_preserves_commas_and_order(self):
        original = [
            sample_row(caption="quiet, then the hook", video_id="FAKE1"),
            sample_row(video_id="FAKE2", video_url="https://youtu.be/FAKE2", status="sent"),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "queue.csv")
            write_queue(path, original)
            self.assertEqual(read_queue(path), original)
            with open(path, encoding="utf-8") as handle:
                header = handle.readline().rstrip("\n")
            self.assertEqual(header, ",".join(COLUMNS))

    def test_wrong_header_is_an_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "queue.csv"
            path.write_text("video_url,caption\nhttps://example.com,hi\n", encoding="utf-8")
            with self.assertRaises(push.QueueFormatError):
                read_queue(str(path))


class TestLength(unittest.TestCase):
    def test_url_counts_as_23(self):
        url = "https://www.youtube.com/watch?v=" + ("a" * 80)
        text = f"hi\n{url}"
        self.assertGreater(len(text), weighted_length(text))
        self.assertEqual(weighted_length(text), len("hi\n") + 23)

    def test_two_urls_each_count_as_23(self):
        text = "see https://example.com/this-is-a-long-link and https://youtu.be/FAKE"
        plain = "see  and "
        self.assertEqual(weighted_length(text), len(plain) + 46)

    def test_exact_280_is_allowed_and_281_is_not(self):
        line2 = "A - B (via @h)"
        self.assertEqual(len(line2), 14)
        url = "https://youtu.be/FAKEVIDEOID0001"
        caption_280 = "a" * (280 - len(line2) - 2 - 23)
        ok = sample_row(
            caption=caption_280,
            artist="A",
            song="B",
            credit_handle="h",
            video_url=url,
        )
        self.assertEqual(weighted_length(format_post(ok)), 280)
        self.assertIsNone(validate_row(ok))

        too_long = dict(ok, caption=caption_280 + "a")
        self.assertEqual(weighted_length(format_post(too_long)), 281)
        reason = validate_row(too_long)
        self.assertIsNotNone(reason)
        self.assertIn("281", reason or "")

    def test_post_format_is_three_lines(self):
        text = format_post(sample_row(credit_handle="@examplelabel"))
        self.assertEqual(
            text,
            "the chorus hits and then nothing happens\n"
            "Example Artist - Fake Song Title (via @examplelabel)\n"
            "https://www.youtube.com/watch?v=FAKEVIDEOID0001",
        )
        self.assertNotIn("@@", text)
        self.assertEqual(len(text.split("\n")), 3)


class TestDedupeAndPlan(unittest.TestCase):
    def test_duplicate_video_id_is_skipped_once(self):
        rows = [
            sample_row(video_id="FAKE1"),
            sample_row(video_id="FAKE1", caption="a second copy of the same clip"),
            sample_row(video_id="FAKE2", video_url="https://youtu.be/FAKE2"),
        ]
        decisions = classify(
            rows,
            remote_by_text={},
            budget=5,
            slots=iter_slot_times(NOW, settings(), set()),
            now=NOW,
        )
        actions = [(item.action, rows[item.index]["video_id"]) for item in decisions]
        self.assertEqual(
            actions,
            [("send", "FAKE1"), ("skip", "FAKE1"), ("send", "FAKE2")],
        )
        self.assertEqual(decisions[1].reason, "duplicate video_id")

    def test_already_posted_video_id_is_not_pushed_again(self):
        rows = [
            sample_row(video_id="FAKE1", status="posted", sent_at="2026-12-01T14:00:00Z"),
            sample_row(video_id="FAKE1", caption="trying this clip again"),
        ]
        decisions = classify(
            rows,
            remote_by_text={},
            budget=5,
            slots=iter_slot_times(NOW, settings(), set()),
            now=NOW,
        )
        self.assertEqual(len(decisions), 1)
        self.assertEqual(decisions[0].action, "skip")
        self.assertEqual(decisions[0].reason, "duplicate video_id")

    def test_invalid_first_copy_does_not_block_a_later_valid_row(self):
        rows = [
            sample_row(video_id="FAKE1", caption=""),
            sample_row(video_id="FAKE1", caption="the room stays quiet"),
        ]
        decisions = classify(
            rows,
            remote_by_text={},
            budget=5,
            slots=iter_slot_times(NOW, settings(), set()),
            now=NOW,
        )
        self.assertEqual(decisions[0].action, "skip")
        self.assertEqual(decisions[0].reason, "missing caption")
        self.assertEqual(decisions[1].action, "send")

    def test_daily_cap_and_queue_room(self):
        self.assertEqual(
            push_budget(
                posts_per_day=3,
                pushed_today=0,
                queue_limit=10,
                scheduled_count=0,
                limit=None,
            ),
            3,
        )
        self.assertEqual(
            push_budget(
                posts_per_day=3,
                pushed_today=0,
                queue_limit=10,
                scheduled_count=9,
                limit=None,
            ),
            1,
        )
        self.assertEqual(
            push_budget(
                posts_per_day=3,
                pushed_today=3,
                queue_limit=10,
                scheduled_count=0,
                limit=None,
            ),
            0,
        )
        self.assertEqual(
            push_budget(
                posts_per_day=3,
                pushed_today=3,
                queue_limit=10,
                scheduled_count=9,
                limit=1,
            ),
            1,
        )

    def test_pushed_today_uses_eastern_date(self):
        rows = [
            sample_row(status="sent", sent_at="2026-12-08T14:00:00Z"),
            sample_row(video_id="FAKE2", status="posted", sent_at="2026-12-08T02:30:00Z"),
        ]
        # 14:00Z is 9:00am EST on Dec 8. 02:30Z is 9:30pm EST on Dec 7.
        self.assertEqual(count_pushed_today(rows, NOW, "America/New_York"), 1)


class TestSchedule(unittest.TestCase):
    def test_winter_slots_are_nine_two_and_eight(self):
        slots = list(iter_slot_times(NOW, settings(), set()))[:3]
        local = [item.astimezone(ZoneInfo("America/New_York")) for item in slots]
        self.assertEqual([(item.hour, item.minute) for item in local], [(9, 0), (14, 0), (20, 0)])
        self.assertEqual(local[0].date().isoformat(), "2026-12-08")
        self.assertEqual(local[2].date().isoformat(), "2026-12-08")
        self.assertEqual(format_due_at(slots[0]), "2026-12-08T14:00:00.000Z")
        self.assertEqual(format_due_at(slots[1]), "2026-12-08T19:00:00.000Z")
        self.assertEqual(format_due_at(slots[2]), "2026-12-09T01:00:00.000Z")

    def test_summer_slots_follow_daylight_time(self):
        now = datetime(2026, 7, 8, 12, 30, tzinfo=timezone.utc)  # 8:30am EDT
        slots = list(iter_slot_times(now, settings(), set()))[:3]
        local = [item.astimezone(ZoneInfo("America/New_York")) for item in slots]
        self.assertEqual([(item.hour, item.minute) for item in local], [(9, 0), (14, 0), (20, 0)])
        self.assertEqual(format_due_at(slots[0]), "2026-07-08T13:00:00.000Z")

    def test_occupied_and_near_slots_are_skipped(self):
        occupied = {datetime(2026, 12, 8, 14, 0, tzinfo=timezone.utc)}
        slots = list(iter_slot_times(NOW, settings(), occupied))[:3]
        self.assertEqual(
            [format_due_at(item) for item in slots],
            [
                "2026-12-08T19:00:00.000Z",
                "2026-12-09T01:00:00.000Z",
                "2026-12-09T14:00:00.000Z",
            ],
        )
        almost_nine = datetime(2026, 12, 8, 13, 50, tzinfo=timezone.utc)  # 8:50am EST
        next_slot = next(iter_slot_times(almost_nine, settings(), set()))
        self.assertEqual(format_due_at(next_slot), "2026-12-08T19:00:00.000Z")


class TestGuard(unittest.TestCase):
    def test_missing_secret_names(self):
        self.assertEqual(
            missing_secret_names({}),
            ["BUFFER_API_KEY", "BUFFER_CHANNEL_ID"],
        )
        self.assertEqual(
            missing_secret_names({"BUFFER_API_KEY": "  ", "BUFFER_CHANNEL_ID": "abc"}),
            ["BUFFER_API_KEY"],
        )
        self.assertEqual(
            missing_secret_names({"BUFFER_API_KEY": "abc", "BUFFER_CHANNEL_ID": ""}),
            ["BUFFER_CHANNEL_ID"],
        )
        self.assertEqual(
            missing_secret_names({"BUFFER_API_KEY": "abc", "BUFFER_CHANNEL_ID": "ch"}),
            [],
        )

    def test_missing_secrets_do_not_call_buffer(self):
        session = ScriptedSession()

        def explode(*_args, **_kwargs):
            raise AssertionError("Buffer was called")

        session.post = explode  # type: ignore[method-assign]
        stdout = io.StringIO()
        stderr = io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = main(argv=[], env={}, session=session, now=NOW)
        self.assertEqual(code, 0)
        self.assertIn("NOTICE: BUFFER_API_KEY is not set", stdout.getvalue())
        self.assertIn("NOTICE: BUFFER_CHANNEL_ID is not set", stdout.getvalue())
        self.assertIn("Nothing was sent to Buffer.", stdout.getvalue())
        self.assertEqual(stderr.getvalue(), "")

    def test_workflow_guard_exits_successfully_before_buffer(self):
        text = (ROOT / ".github" / "workflows" / "push.yml").read_text(encoding="utf-8")
        self.assertIn('cron: "30 12 * * *"', text)
        self.assertIn("workflow_dispatch", text)
        self.assertIn("BUFFER_API_KEY", text)
        self.assertIn("BUFFER_CHANNEL_ID", text)
        self.assertIn("contents: write", text)
        self.assertIn("::notice title=Buffer secrets::", text)
        self.assertIn("exit 0", text)
        self.assertIn('POSTS_PER_DAY: "3"', text)
        self.assertIn('POST_TIMES: "09:00,14:00,20:00"', text)
        self.assertLess(
            text.index("Check Buffer secrets"),
            text.index("Check out repository"),
        )
        self.assertNotIn("tweepy", text)
        self.assertNotIn("api.twitter.com", text)
        self.assertNotIn("api.x.com", text)


class TestRun(unittest.TestCase):
    def test_dry_run_prints_posts_and_does_not_write(self):
        session = ScriptedSession()
        rows = read_queue(str(FIXTURE))
        code, stdout, stderr, saved = run_main(rows, session, argv=["--dry-run"])
        self.assertEqual(code, 0, stderr)
        self.assertEqual(saved[0]["status"], "queued")
        self.assertEqual(saved[1]["status"], "queued")
        self.assertIn("DRY RUN SEND video_id=FAKEVIDEOID0001 at 2026-12-08T14:00:00.000Z", stdout)
        self.assertIn("Example Artist - Fake Song Title (via @examplelabel)", stdout)
        self.assertIn("DRY RUN SEND video_id=FAKEVIDEOID0002 at 2026-12-08T19:00:00.000Z", stdout)
        self.assertTrue(all("createPost" not in call["query"] for call in session.calls))
        self.assertTrue(any("channel(" in call["query"] for call in session.calls))

    def test_sends_in_order_and_marks_sent(self):
        session = ScriptedSession()
        rows = read_queue(str(FIXTURE))
        code, stdout, stderr, saved = run_main(rows, session, argv=["--limit", "2"])
        self.assertEqual(code, 0, stderr)
        self.assertEqual(saved[0]["status"], "sent")
        self.assertEqual(saved[0]["sent_at"], "2026-12-08T12:30:00Z")
        self.assertEqual(saved[1]["status"], "sent")
        self.assertEqual(saved[1]["sent_at"], "2026-12-08T12:30:00Z")
        creates = [call for call in session.calls if "createPost" in call["query"]]
        self.assertEqual(len(creates), 2)
        first = creates[0]["variables"]["input"]
        self.assertEqual(first["mode"], "customScheduled")
        self.assertEqual(first["schedulingType"], "automatic")
        self.assertEqual(first["channelId"], "channel-test")
        self.assertEqual(first["dueAt"], "2026-12-08T14:00:00.000Z")
        self.assertEqual(first["text"].split("\n")[0], rows[0]["caption"])
        self.assertIn("SEND video_id=FAKEVIDEOID0001", stdout)

    def test_limit_one_leaves_the_rest_queued(self):
        session = ScriptedSession()
        rows = read_queue(str(FIXTURE))
        code, _stdout, stderr, saved = run_main(rows, session, argv=["--limit", "1"])
        self.assertEqual(code, 0, stderr)
        self.assertEqual([row["status"] for row in saved], ["sent", "queued"])
        creates = [call for call in session.calls if "createPost" in call["query"]]
        self.assertEqual(len(creates), 1)

    def test_queue_room_blocks_extra_posts(self):
        session = ScriptedSession()
        session.scheduled = [
            {"id": f"p{i}", "text": f"other post {i}", "status": "scheduled", "dueAt": None}
            for i in range(9)
        ]
        rows = read_queue(str(FIXTURE))
        code, stdout, stderr, saved = run_main(rows, session)
        self.assertEqual(code, 0, stderr)
        self.assertIn("Scheduled in Buffer: 9/10", stdout)
        self.assertEqual([row["status"] for row in saved], ["sent", "queued"])
        creates = [call for call in session.calls if "createPost" in call["query"]]
        self.assertEqual(len(creates), 1)

    def test_over_long_row_is_skipped_and_logged(self):
        session = ScriptedSession()
        rows = [
            sample_row(caption="x" * 300, video_id="FAKE-LONG"),
            sample_row(video_id="FAKE-OK", video_url="https://youtu.be/FAKE-OK"),
        ]
        code, stdout, stderr, saved = run_main(rows, session, argv=["--limit", "1"])
        self.assertEqual(code, 0, stderr)
        self.assertEqual(saved[0]["status"], "skipped")
        self.assertIn("SKIP video_id=FAKE-LONG", stdout)
        self.assertIn("280", stdout)
        self.assertEqual(saved[1]["status"], "sent")

    def test_duplicate_is_not_created(self):
        session = ScriptedSession()
        rows = [
            sample_row(video_id="FAKE1", status="posted", sent_at="2026-12-07T15:00:00Z"),
            sample_row(video_id="FAKE1", caption="same clip again"),
        ]
        code, stdout, stderr, saved = run_main(rows, session)
        self.assertEqual(code, 0, stderr)
        self.assertEqual(saved[1]["status"], "skipped")
        self.assertIn("duplicate video_id", stdout)
        self.assertTrue(all("createPost" not in call["query"] for call in session.calls))

    def test_existing_buffer_post_is_not_created_again(self):
        session = ScriptedSession()
        row = sample_row()
        session.scheduled = [
            {
                "id": "already",
                "text": format_post(row),
                "status": "scheduled",
                "dueAt": "2026-12-08T14:00:00.000Z",
                "createdAt": "2026-12-08T12:00:00.000Z",
                "externalLink": None,
            }
        ]
        code, stdout, stderr, saved = run_main([row], session)
        self.assertEqual(code, 0, stderr)
        self.assertEqual(saved[0]["status"], "sent")
        self.assertEqual(saved[0]["sent_at"], "2026-12-08T12:00:00Z")
        self.assertIn("ALREADY IN BUFFER", stdout)
        self.assertTrue(all("createPost" not in call["query"] for call in session.calls))

    def test_sent_row_becomes_posted_when_link_exists(self):
        session = ScriptedSession()
        row = sample_row(status="sent", sent_at="2026-12-07T14:00:00Z")
        session.sent = [
            {
                "id": "went-out",
                "text": format_post(row),
                "status": "sent",
                "dueAt": "2026-12-07T14:00:00.000Z",
                "sentAt": "2026-12-07T14:00:05.000Z",
                "externalLink": "https://x.com/example/status/1",
            }
        ]
        code, stdout, stderr, saved = run_main([row], session)
        self.assertEqual(code, 0, stderr)
        self.assertEqual(saved[0]["status"], "posted")
        self.assertEqual(saved[0]["post_url"], "https://x.com/example/status/1")
        self.assertEqual(saved[0]["sent_at"], "2026-12-07T14:00:00Z")
        self.assertIn("POSTED video_id=FAKEVIDEOID0001", stdout)
        self.assertTrue(all("createPost" not in call["query"] for call in session.calls))

    def test_buffer_refusal_fails_loudly(self):
        session = ScriptedSession()
        session.fail_create_message = "Queue is full"
        code, _stdout, stderr, saved = run_main([sample_row()], session)
        self.assertEqual(code, 1)
        self.assertIn("ERROR: Buffer refused the post: Queue is full", stderr)
        self.assertEqual(saved[0]["status"], "queued")

    def test_http_error_fails_loudly(self):
        session = ScriptedSession()
        session.http_error = (401, {"errors": [{"message": "Unauthorized"}]})
        code, _stdout, stderr, saved = run_main([sample_row()], session)
        self.assertEqual(code, 1)
        self.assertIn("ERROR: Buffer API HTTP 401: Unauthorized", stderr)
        self.assertEqual(saved[0]["status"], "queued")
        self.assertNotIn("test-key", stderr)

    def test_pagination_counts_every_scheduled_post(self):
        session = ScriptedSession()
        session.pages = {
            "scheduled": [
                [
                    {"id": f"a{i}", "text": f"keep {i}", "status": "scheduled", "dueAt": None}
                    for i in range(6)
                ],
                [
                    {"id": f"b{i}", "text": f"more {i}", "status": "scheduled", "dueAt": None}
                    for i in range(4)
                ],
            ]
        }
        code, stdout, stderr, saved = run_main([sample_row()], session)
        self.assertEqual(code, 0, stderr)
        self.assertIn("Scheduled in Buffer: 10/10", stdout)
        self.assertEqual(saved[0]["status"], "queued")
        self.assertTrue(all("createPost" not in call["query"] for call in session.calls))

    def test_source_does_not_call_the_x_api(self):
        source = (ROOT / "push_to_buffer.py").read_text(encoding="utf-8")
        for banned in ("tweepy", "api.twitter.com", "api.x.com", "TWITTER_API", "X_API_KEY"):
            self.assertNotIn(banned, source)

    def test_bad_limit_is_an_error(self):
        stdout = io.StringIO()
        stderr = io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = main(
                argv=["--limit", "-3"],
                env={"BUFFER_API_KEY": "test-key", "BUFFER_CHANNEL_ID": "channel-test"},
                now=NOW,
            )
        self.assertEqual(code, 1)
        self.assertIn("--limit must be 0 or greater", stderr.getvalue())


class TestSettings(unittest.TestCase):
    def test_env_overrides_defaults(self):
        loaded = load_settings(
            {
                "POSTS_PER_DAY": "5",
                "POST_TIMES": "10:00, 16:00",
                "TIMEZONE": "America/New_York",
            }
        )
        self.assertEqual(loaded.posts_per_day, 5)
        self.assertEqual(loaded.post_times, ("10:00", "16:00"))
        self.assertEqual(loaded.queue_limit, 10)

    def test_unknown_timezone_is_an_error(self):
        with self.assertRaises(push.ConfigError):
            load_settings({"TIMEZONE": "Not/AZone"})


if __name__ == "__main__":
    unittest.main()
