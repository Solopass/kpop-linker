#!/usr/bin/env python3
"""Fill a Buffer queue from queue.csv.

Scheduling uses Buffer's createPost mutation with mode customScheduled and an
explicit dueAt. That is the API option that places a post at a clock time, so
POST_TIMES (default 09:00, 14:00, 20:00 America/New_York) are the publish
times. addToQueue would follow a second schedule configured inside Buffer
instead.

X channels publish with schedulingType automatic. This script never calls the
X API.

Reads BUFFER_API_KEY and BUFFER_CHANNEL_ID from the environment. If either is
missing it prints a notice and exits 0 without calling Buffer.
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import sys
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests

import config

API_URL = "https://api.buffer.com"
COLUMNS = [
    "video_url",
    "video_id",
    "artist",
    "song",
    "credit_handle",
    "caption",
    "status",
    "sent_at",
    "post_url",
]
STATUSES = {"queued", "sent", "posted", "skipped"}
URL_WEIGHT = 23
MAX_WEIGHTED_LENGTH = 280
URL_RE = re.compile(r"https?://[^\s<>\"]+", re.IGNORECASE)

CHANNEL_QUERY = """
query Channel($id: ChannelId!) {
  channel(input: { id: $id }) {
    id
    name
    service
    organizationId
    isLocked
    isDisconnected
  }
}
"""

POSTS_QUERY = """
query Posts(
  $organizationId: OrganizationId!
  $channelId: ChannelId!
  $status: [PostStatus!]
  $after: String
  $sortField: PostSortableKey!
  $sortDirection: SortDirection!
) {
  posts(
    first: 50
    after: $after
    input: {
      organizationId: $organizationId
      filter: { status: $status, channelIds: [$channelId] }
      sort: [{ field: $sortField, direction: $sortDirection }]
    }
  ) {
    edges {
      node {
        id
        text
        status
        dueAt
        sentAt
        externalLink
        createdAt
      }
    }
    pageInfo {
      hasNextPage
      endCursor
    }
  }
}
"""

CREATE_POST_MUTATION = """
mutation CreatePost($input: CreatePostInput!) {
  createPost(input: $input) {
    __typename
    ... on PostActionSuccess {
      post {
        id
        dueAt
        status
        externalLink
      }
    }
    ... on MutationError {
      message
    }
  }
}
"""


class ConfigError(Exception):
    """The local settings or command line cannot be used."""


class QueueFormatError(Exception):
    """queue.csv is missing or its header is wrong."""


class BufferError(Exception):
    """A Buffer request failed or Buffer refused the post."""


@dataclass(frozen=True)
class Settings:
    posts_per_day: int
    post_times: tuple[str, ...]
    timezone: str
    queue_limit: int
    min_lead: timedelta
    horizon_days: int


@dataclass(frozen=True)
class Decision:
    index: int
    action: str
    reason: str = ""
    text: str = ""
    due_at: datetime | None = None
    post_url: str = ""
    recorded_at: str = ""


class FriendlyParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise ConfigError(message)


def missing_secret_names(env: Mapping[str, str]) -> list[str]:
    """Return the required secret names that are unset or blank."""
    missing = []
    if not (env.get("BUFFER_API_KEY") or "").strip():
        missing.append("BUFFER_API_KEY")
    if not (env.get("BUFFER_CHANNEL_ID") or "").strip():
        missing.append("BUFFER_CHANNEL_ID")
    return missing


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    source: Mapping[str, str] = os.environ if env is None else env

    def pick(key: str, default: str) -> str:
        value = source.get(key)
        if value is None or not str(value).strip():
            return default
        return str(value).strip()

    raw_posts = pick("POSTS_PER_DAY", str(config.POSTS_PER_DAY))
    try:
        posts_per_day = int(raw_posts)
    except ValueError as exc:
        raise ConfigError(f"POSTS_PER_DAY must be an integer, got {raw_posts!r}.") from exc
    if posts_per_day < 0:
        raise ConfigError("POSTS_PER_DAY must be 0 or greater.")

    raw_times = pick("POST_TIMES", ",".join(config.POST_TIMES))
    post_times = tuple(part.strip() for part in raw_times.split(",") if part.strip())
    if not post_times:
        raise ConfigError("POST_TIMES must list at least one HH:MM time.")
    for value in post_times:
        _parse_hhmm(value)

    timezone_name = pick("TIMEZONE", config.TIMEZONE)
    try:
        ZoneInfo(timezone_name)
    except ZoneInfoNotFoundError as exc:
        raise ConfigError(f"TIMEZONE is not a known timezone: {timezone_name}.") from exc

    return Settings(
        posts_per_day=posts_per_day,
        post_times=post_times,
        timezone=timezone_name,
        queue_limit=config.FREE_QUEUE_LIMIT,
        min_lead=timedelta(minutes=config.MIN_LEAD_MINUTES),
        horizon_days=config.HORIZON_DAYS,
    )


def _parse_hhmm(value: str) -> tuple[int, int]:
    parts = value.split(":")
    if len(parts) != 2:
        raise ConfigError(f"POST_TIMES entry {value!r} must look like HH:MM.")
    try:
        hour = int(parts[0])
        minute = int(parts[1])
    except ValueError as exc:
        raise ConfigError(f"POST_TIMES entry {value!r} must look like HH:MM.") from exc
    if hour < 0 or hour > 23 or minute < 0 or minute > 59:
        raise ConfigError(f"POST_TIMES entry {value!r} is not a valid clock time.")
    return hour, minute


def read_queue(path: str) -> list[dict[str, str]]:
    try:
        handle = open(path, newline="", encoding="utf-8-sig")
    except FileNotFoundError as exc:
        raise QueueFormatError(f"Queue file not found: {path}") from exc
    with handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise QueueFormatError(
                f"{path} is empty; expected header: {','.join(COLUMNS)}"
            )
        header = [name.strip() for name in reader.fieldnames]
        if header != COLUMNS:
            raise QueueFormatError(
                f"{path} header is {','.join(header)}; expected {','.join(COLUMNS)}"
            )
        rows: list[dict[str, str]] = []
        for raw in reader:
            if all(not (value or "").strip() for value in raw.values()):
                continue
            rows.append({column: (raw.get(column) or "").strip() for column in COLUMNS})
        return rows


def write_queue(path: str, rows: Sequence[Mapping[str, str]]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({column: row.get(column, "") for column in COLUMNS})


def weighted_length(text: str) -> int:
    """Character length, counting each http(s) URL as URL_WEIGHT characters."""
    length = 0
    cursor = 0
    for match in URL_RE.finditer(text):
        length += match.start() - cursor
        length += URL_WEIGHT
        cursor = match.end()
    length += len(text) - cursor
    return length


def format_post(row: Mapping[str, str]) -> str:
    handle = row["credit_handle"].strip().lstrip("@")
    return (
        f"{row['caption'].strip()}\n"
        f"{row['artist'].strip()} - {row['song'].strip()} (via @{handle})\n"
        f"{row['video_url'].strip()}"
    )


def validate_row(row: Mapping[str, str]) -> str | None:
    """Return a skip reason, or None when the row can be posted."""
    for field in ("video_url", "video_id", "artist", "song", "credit_handle", "caption"):
        if not (row.get(field) or "").strip():
            return f"missing {field}"
    for field in ("caption", "artist", "song", "credit_handle"):
        if "\n" in row[field] or "\r" in row[field]:
            return f"{field} contains a newline"
    if not row["credit_handle"].strip().lstrip("@"):
        return "missing credit_handle"
    url = row["video_url"].strip()
    if not url.lower().startswith(("http://", "https://")):
        return "video_url must be an http(s) URL"
    length = weighted_length(format_post(row))
    if length > MAX_WEIGHTED_LENGTH:
        return (
            f"post is {length} chars "
            f"(limit {MAX_WEIGHTED_LENGTH}, URLs count as {URL_WEIGHT})"
        )
    return None


def parse_iso(value: str) -> datetime:
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def format_iso_z(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def format_due_at(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def count_pushed_today(
    rows: Sequence[Mapping[str, str]], now: datetime, timezone_name: str
) -> int:
    zone = ZoneInfo(timezone_name)
    today = now.astimezone(zone).date()
    count = 0
    for row in rows:
        if row.get("status") not in {"sent", "posted"}:
            continue
        raw = (row.get("sent_at") or "").strip()
        if not raw:
            continue
        try:
            sent_on = parse_iso(raw).astimezone(zone).date()
        except ValueError:
            continue
        if sent_on == today:
            count += 1
    return count


def count_remote_created_today(
    rows: Sequence[Mapping[str, str]],
    remote_by_text: Mapping[str, Mapping[str, object]],
    now: datetime,
    timezone_name: str,
) -> int:
    """Queued rows already created in Buffer today, before the CSV recorded them.

    A failed run can leave the post in Buffer and the CSV still queued. Those
    rows count toward today's cap so the retry does not create another batch.
    """
    zone = ZoneInfo(timezone_name)
    today = now.astimezone(zone).date()
    count = 0
    seen: set[str] = set()
    for row in rows:
        if row.get("status") != "queued":
            continue
        video_id = (row.get("video_id") or "").strip()
        if not video_id or video_id in seen or validate_row(row):
            continue
        remote = remote_by_text.get(format_post(row).strip())
        if remote is None:
            continue
        raw = str(remote.get("createdAt") or remote.get("sentAt") or "").strip()
        if not raw:
            continue
        try:
            created_on = parse_iso(raw).astimezone(zone).date()
        except ValueError:
            continue
        if created_on == today:
            seen.add(video_id)
            count += 1
    return count


def push_budget(
    *,
    posts_per_day: int,
    pushed_today: int,
    queue_limit: int,
    scheduled_count: int,
    limit: int | None,
) -> int:
    """How many new posts this run may create."""
    room = max(0, queue_limit - scheduled_count)
    if limit is not None:
        return max(0, min(limit, room))
    daily = max(0, posts_per_day - pushed_today)
    return min(daily, room)


def iter_slot_times(
    now: datetime,
    settings: Settings,
    occupied: set[datetime],
) -> Iterator[datetime]:
    """Yield future POST_TIMES instants that are not already occupied."""
    if now.tzinfo is None:
        raise ConfigError("The current time must be timezone-aware.")
    zone = ZoneInfo(settings.timezone)
    occupied_minutes = {
        item.astimezone(timezone.utc).replace(second=0, microsecond=0)
        for item in occupied
    }
    earliest = now.astimezone(timezone.utc) + settings.min_lead
    day = now.astimezone(zone).date()
    for _ in range(settings.horizon_days):
        for hhmm in settings.post_times:
            hour, minute = _parse_hhmm(hhmm)
            local = datetime(day.year, day.month, day.day, hour, minute, tzinfo=zone)
            utc = local.astimezone(timezone.utc)
            if utc < earliest:
                continue
            minute_key = utc.replace(second=0, microsecond=0)
            if minute_key in occupied_minutes:
                continue
            occupied_minutes.add(minute_key)
            yield utc
        day += timedelta(days=1)


def index_remote(posts: Sequence[Mapping[str, object]]) -> dict[str, Mapping[str, object]]:
    """Map post text to the best matching scheduled or sent Buffer post."""
    ranked: dict[str, Mapping[str, object]] = {}
    for post in posts:
        text = str(post.get("text") or "").strip()
        if not text:
            continue
        current = ranked.get(text)
        if current is None or _remote_rank(post) > _remote_rank(current):
            ranked[text] = post
    return ranked


def _remote_rank(post: Mapping[str, object]) -> tuple[int, int]:
    status = str(post.get("status") or "").lower()
    has_link = 1 if str(post.get("externalLink") or "").strip() else 0
    status_rank = 2 if status == "sent" else 1 if status == "scheduled" else 0
    return (has_link, status_rank)


def posted_updates(
    rows: Sequence[Mapping[str, str]], sent_posts: Sequence[Mapping[str, object]]
) -> list[tuple[int, str]]:
    """Rows already marked sent whose Buffer post now has an externalLink."""
    links: dict[str, str] = {}
    for post in sent_posts:
        link = str(post.get("externalLink") or "").strip()
        text = str(post.get("text") or "").strip()
        if text and link:
            links[text] = link
    updates: list[tuple[int, str]] = []
    for index, row in enumerate(rows):
        if row.get("status") != "sent":
            continue
        if validate_row(row):
            continue
        link = links.get(format_post(row).strip())
        if link and row.get("post_url") != link:
            updates.append((index, link))
    return updates


def classify(
    rows: Sequence[Mapping[str, str]],
    *,
    remote_by_text: Mapping[str, Mapping[str, object]],
    budget: int,
    slots: Iterator[datetime],
    now: datetime,
) -> list[Decision]:
    claimed: set[str] = set()
    for row in rows:
        video_id = (row.get("video_id") or "").strip()
        if video_id and row.get("status") in {"sent", "posted"}:
            claimed.add(video_id)

    decisions: list[Decision] = []
    sends = 0
    for index, row in enumerate(rows):
        status = (row.get("status") or "").strip()
        video_id = (row.get("video_id") or "").strip()
        if status != "queued":
            if status not in STATUSES:
                decisions.append(
                    Decision(index, "skip", reason=f"unknown status {status!r}")
                )
            continue
        if video_id and video_id in claimed:
            decisions.append(Decision(index, "skip", reason="duplicate video_id"))
            continue
        reason = validate_row(row)
        if reason:
            decisions.append(Decision(index, "skip", reason=reason))
            continue
        text = format_post(row)
        remote = remote_by_text.get(text.strip())
        if remote is not None:
            decisions.append(_adopt(index, remote, now))
            claimed.add(video_id)
            continue
        if sends >= budget:
            # Keep the earliest queued copy. A later duplicate must not jump ahead.
            claimed.add(video_id)
            continue
        try:
            due_at = next(slots)
        except StopIteration as exc:
            raise ConfigError(
                "No open schedule slot is left within the configured horizon."
            ) from exc
        decisions.append(Decision(index, "send", text=text, due_at=due_at))
        claimed.add(video_id)
        sends += 1
    return decisions


def _adopt(index: int, remote: Mapping[str, object], now: datetime) -> Decision:
    status = str(remote.get("status") or "").lower()
    link = str(remote.get("externalLink") or "").strip()
    recorded = _recorded_at(remote, now)
    if status == "sent" and link:
        return Decision(index, "posted", post_url=link, recorded_at=recorded)
    return Decision(index, "sent", recorded_at=recorded)


def _recorded_at(remote: Mapping[str, object], now: datetime) -> str:
    for key in ("createdAt", "sentAt"):
        raw = str(remote.get(key) or "").strip()
        if not raw:
            continue
        try:
            return format_iso_z(parse_iso(raw))
        except ValueError:
            continue
    return format_iso_z(now)


class BufferClient:
    def __init__(self, api_key: str, session: requests.Session | None = None) -> None:
        self.api_key = api_key
        self.session = session or requests.Session()

    def graphql(self, query: str, variables: Mapping[str, object] | None = None) -> dict:
        try:
            response = self.session.post(
                API_URL,
                headers={
                    "Authorization": f"Bearer {self.api_key}",
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
                json={"query": query, "variables": dict(variables or {})},
                timeout=30,
            )
        except requests.RequestException as exc:
            detail = _redact(str(exc), self.api_key)
            raise BufferError(f"Could not reach Buffer at {API_URL}: {detail}") from exc

        if response.status_code == 429:
            retry_after = response.headers.get("Retry-After", "unknown")
            raise BufferError(
                f"Buffer rate limit exceeded (HTTP 429). Retry after {retry_after} seconds."
            )

        try:
            payload = response.json()
        except ValueError as exc:
            body = _redact(response.text[:300], self.api_key)
            raise BufferError(
                f"Buffer API HTTP {response.status_code} returned a non-JSON body: {body}"
            ) from exc

        if response.status_code >= 400:
            message = _graphql_error_message(payload) or _redact(response.text[:300], self.api_key)
            raise BufferError(f"Buffer API HTTP {response.status_code}: {message}")
        if isinstance(payload, dict) and payload.get("errors"):
            raise BufferError(f"Buffer API error: {_graphql_error_message(payload)}")
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), dict):
            raise BufferError("Buffer API returned a response without data.")
        return payload["data"]

    def get_channel(self, channel_id: str) -> dict:
        data = self.graphql(CHANNEL_QUERY, {"id": channel_id})
        channel = data.get("channel")
        if not isinstance(channel, dict) or not channel.get("id"):
            raise BufferError(f"Buffer did not return channel {channel_id}.")
        return channel

    def list_posts(self, organization_id: str, channel_id: str, status: str) -> list[dict]:
        posts: list[dict] = []
        after = None
        sort_field = "dueAt" if status == "scheduled" else "createdAt"
        sort_direction = "asc" if status == "scheduled" else "desc"
        for page in range(5):
            data = self.graphql(
                POSTS_QUERY,
                {
                    "organizationId": organization_id,
                    "channelId": channel_id,
                    "status": [status],
                    "after": after,
                    "sortField": sort_field,
                    "sortDirection": sort_direction,
                },
            )
            connection = data.get("posts") or {}
            for edge in connection.get("edges") or []:
                node = (edge or {}).get("node")
                if isinstance(node, dict):
                    posts.append(node)
            page_info = connection.get("pageInfo") or {}
            if not page_info.get("hasNextPage"):
                return posts
            after = page_info.get("endCursor")
            if not after:
                raise BufferError("Buffer said another posts page exists but sent no cursor.")
            if page == 4:
                raise BufferError(
                    "Buffer returned more than 250 posts. Refusing to add posts without a full count."
                )
        return posts

    def create_post(self, channel_id: str, text: str, due_at: datetime) -> dict:
        data = self.graphql(
            CREATE_POST_MUTATION,
            {
                "input": {
                    "text": text,
                    "channelId": channel_id,
                    "schedulingType": "automatic",
                    "mode": "customScheduled",
                    "dueAt": format_due_at(due_at),
                }
            },
        )
        result = data.get("createPost")
        if not isinstance(result, dict):
            raise BufferError("Buffer createPost returned no data.")
        post = result.get("post")
        if result.get("__typename") == "PostActionSuccess" or (
            isinstance(post, dict) and post.get("id") and "message" not in result
        ):
            if not isinstance(post, dict) or not post.get("id"):
                raise BufferError("Buffer createPost succeeded but returned no post id.")
            return post
        message = result.get("message") or result.get("__typename") or "unknown error"
        raise BufferError(f"Buffer refused the post: {message}")


def _graphql_error_message(payload: object) -> str:
    if not isinstance(payload, dict):
        return ""
    messages = []
    for error in payload.get("errors") or []:
        if isinstance(error, dict):
            messages.append(str(error.get("message") or error))
        else:
            messages.append(str(error))
    return "; ".join(messages)


def _redact(text: str, secret: str) -> str:
    if secret and secret in text:
        return text.replace(secret, "[redacted]")
    return text


def _parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = FriendlyParser(description="Push queued rows from queue.csv to Buffer.")
    parser.add_argument("--queue", default="queue.csv", help="Path to queue.csv")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print posts that would be sent. Do not call Buffer write endpoints.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Max posts to create this run. Replaces POSTS_PER_DAY for the run.",
    )
    args = parser.parse_args(list(argv))
    if args.limit is not None and args.limit < 0:
        raise ConfigError("--limit must be 0 or greater.")
    return args


def _check_channel(channel: Mapping[str, object], channel_id: str) -> str:
    if channel.get("isLocked") is True:
        raise BufferError(
            f"Buffer channel {channel_id} is locked. Unlock it on the free plan before posting."
        )
    if channel.get("isDisconnected") is True:
        raise BufferError(
            f"Buffer channel {channel_id} is disconnected. Reconnect X in Buffer before posting."
        )
    service = str(channel.get("service") or "")
    if service != "twitter":
        name = channel.get("name") or channel_id
        raise BufferError(
            f"Buffer channel {name} ({channel_id}) is service {service or 'unknown'}. "
            "This automation posts to X, which Buffer calls twitter."
        )
    organization_id = str(channel.get("organizationId") or "").strip()
    if not organization_id:
        raise BufferError(f"Buffer channel {channel_id} did not include an organization id.")
    return organization_id


def _occupied(posts: Sequence[Mapping[str, object]]) -> set[datetime]:
    occupied: set[datetime] = set()
    for post in posts:
        raw = str(post.get("dueAt") or "").strip()
        if not raw:
            continue
        try:
            occupied.add(parse_iso(raw))
        except ValueError:
            continue
    return occupied


def run(
    argv: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
    session: requests.Session | None = None,
    settings: Settings | None = None,
    now: datetime | None = None,
) -> int:
    environment: Mapping[str, str] = os.environ if env is None else env
    missing = missing_secret_names(environment)
    if missing:
        for name in missing:
            print(
                f"NOTICE: {name} is not set. Add it under Settings > Secrets and variables > Actions. "
                "Nothing was sent to Buffer."
            )
        return 0

    args = _parse_args(sys.argv[1:] if argv is None else argv)
    active_settings = settings or load_settings(environment)
    moment = now or datetime.now(timezone.utc)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)

    rows = read_queue(args.queue)
    client = BufferClient(environment["BUFFER_API_KEY"].strip(), session=session)
    channel_id = environment["BUFFER_CHANNEL_ID"].strip()
    channel = client.get_channel(channel_id)
    organization_id = _check_channel(channel, channel_id)
    scheduled = client.list_posts(organization_id, channel_id, "scheduled")
    sent = client.list_posts(organization_id, channel_id, "sent")

    prefix = "DRY RUN " if args.dry_run else ""
    for index, link in posted_updates(rows, sent):
        video_id = rows[index]["video_id"]
        print(f"{prefix}POSTED video_id={video_id} url={link}")
        if args.dry_run:
            continue
        rows[index]["status"] = "posted"
        rows[index]["post_url"] = link
        write_queue(args.queue, rows)

    remote_by_text = index_remote([*scheduled, *sent])
    pushed_today = count_pushed_today(rows, moment, active_settings.timezone)
    pushed_today += count_remote_created_today(
        rows, remote_by_text, moment, active_settings.timezone
    )
    budget = push_budget(
        posts_per_day=active_settings.posts_per_day,
        pushed_today=pushed_today,
        queue_limit=active_settings.queue_limit,
        scheduled_count=len(scheduled),
        limit=args.limit,
    )
    cap_label = (
        f"limit {args.limit}"
        if args.limit is not None
        else f"daily cap {active_settings.posts_per_day}"
    )
    print(
        f"Scheduled in Buffer: {len(scheduled)}/{active_settings.queue_limit}. "
        f"Sent today ({active_settings.timezone}): {pushed_today}. "
        f"This run will add up to {budget} post(s) ({cap_label})."
    )

    decisions = classify(
        rows,
        remote_by_text=remote_by_text,
        budget=budget,
        slots=iter_slot_times(moment, active_settings, _occupied(scheduled)),
        now=moment,
    )
    for decision in decisions:
        _apply_decision(
            decision,
            rows=rows,
            queue_path=args.queue,
            dry_run=args.dry_run,
            client=client,
            channel_id=channel_id,
            now=moment,
            prefix=prefix,
        )
    if not decisions and not any(row["status"] == "queued" for row in rows):
        print("No queued rows.")
    return 0


def _apply_decision(
    decision: Decision,
    *,
    rows: list[dict[str, str]],
    queue_path: str,
    dry_run: bool,
    client: BufferClient,
    channel_id: str,
    now: datetime,
    prefix: str,
) -> None:
    row = rows[decision.index]
    video_id = row["video_id"] or "(blank)"
    if decision.action == "skip":
        print(f"{prefix}SKIP video_id={video_id} reason={decision.reason}")
        if dry_run:
            return
        row["status"] = "skipped"
        write_queue(queue_path, rows)
        return

    if decision.action == "send":
        if decision.due_at is None:
            raise ConfigError(f"No schedule time for video_id={video_id}.")
        due = format_due_at(decision.due_at)
        print(f"{prefix}SEND video_id={video_id} at {due}")
        print(decision.text)
        print("---")
        if dry_run:
            return
        client.create_post(channel_id, decision.text, decision.due_at)
        row["status"] = "sent"
        row["sent_at"] = format_iso_z(now)
        write_queue(queue_path, rows)
        return

    if decision.action == "posted":
        print(f"{prefix}POSTED video_id={video_id} url={decision.post_url}")
        if dry_run:
            return
        row["status"] = "posted"
        row["post_url"] = decision.post_url
        if not row["sent_at"]:
            row["sent_at"] = decision.recorded_at or format_iso_z(now)
        write_queue(queue_path, rows)
        return

    if decision.action == "sent":
        print(f"{prefix}ALREADY IN BUFFER video_id={video_id}; marked sent without creating another post.")
        if dry_run:
            return
        row["status"] = "sent"
        if not row["sent_at"]:
            row["sent_at"] = decision.recorded_at or format_iso_z(now)
        write_queue(queue_path, rows)
        return

    raise ConfigError(f"Unknown queue action {decision.action!r}.")


def main(
    argv: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
    session: requests.Session | None = None,
    settings: Settings | None = None,
    now: datetime | None = None,
) -> int:
    try:
        return run(argv=argv, env=env, session=session, settings=settings, now=now)
    except (BufferError, ConfigError, QueueFormatError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
