# kpop-linker

A daily job that keeps a [Buffer](https://buffer.com) queue filled from `queue.csv`. Buffer's free plan publishes the posts to one X account. This repo does not call the X API and does not store API keys.

## What it does

`push_to_buffer.py` reads `queue.csv` and, for the next `status=queued` rows:

1. Asks Buffer how many posts are already `scheduled` on the channel.
2. Creates only enough posts to stay within the free-plan queue (10 scheduled posts on that channel) and within `POSTS_PER_DAY` new posts for the current America/New_York day.
3. Schedules each one at the next open clock time.
4. Sets `status=sent` and `sent_at` (ISO 8601, UTC).

On a later run, posts Buffer has published are updated to `status=posted` and `post_url` when the post's `externalLink` is present. A `video_id` that is already `sent` or `posted`, or already sitting in Buffer with the same text, is not created again.

Rows that are too long, incomplete, or a duplicate `video_id` are set to `status=skipped` and the reason is printed in the log.

`queue.csv` is header-only until you add rows. `tests/fixtures/queue_examples.csv` has two fake examples.

## Post format

Each post is exactly three lines:

```
<caption>
<artist> - <song> (via @<credit_handle>)
<video_url>
```

A leading `@` on `credit_handle` is stripped so the credit is not `@@`. The text must be 280 characters or fewer. Every `http://` or `https://` URL counts as 23 characters, which is how X counts a wrapped link.

## Schedule

Buffer's API can add a post to the channel queue (`mode: addToQueue`) or set an exact time (`mode: customScheduled` with `dueAt`). This project uses **customScheduled**. The times in this repo are then the times Buffer publishes, without a second schedule to maintain in the Buffer UI. X channels use `schedulingType: automatic` (Buffer publishes; it does not send a mobile reminder).

Default clock times are **9:00am, 2:00pm, and 8:00pm America/New_York**. A time that is already taken, or less than 15 minutes away, is skipped and the post moves to the next open time. Those times can fall on a later day when today's slots are full or already past.

The workflow runs at **12:30 UTC** every day. That is **7:30am Eastern Standard Time** and **8:30am Eastern Daylight Time**, both before the 9:00am slot.

Each run creates at most `POSTS_PER_DAY` posts (default 3), minus any rows already marked sent or posted earlier that same Eastern day. It also never pushes the channel's scheduled count above 10. With the default, the queue stays a few posts deep and publishes three times a day. Raising `POSTS_PER_DAY` fills more of the 10 slots, still capped at 10.

## Free plan limits

Checked against Buffer's docs on 8 Dec 2026.

Posting limits, from the [pricing page](https://buffer.com/pricing) and [How many posts can I schedule in advance?](https://support.buffer.com/en-us/articles/how-many-posts-can-i-schedule-in-advance-Kmy2IEecqm):

- 3 channels
- 10 scheduled posts per channel at a time (a slot frees when that post publishes). Three channels can hold 30 scheduled posts in total.

API limits, from [Buffer API rate limits](https://developers.buffer.com/guides/api-limits.html):

- 1 API key and 1 app client on the Free plan
- 150 requests per 15 minutes
- 600 requests per 24 hours
- 1,000 requests per channel per 30 days, up to 3,000

The [pricing page](https://buffer.com/pricing) currently lists **5** API keys for Free, and the same 1,000 requests per channel per month up to 3,000. The API limits guide and the pricing page disagree on the key count. This project follows the API limits guide for request quotas. It only needs one key. The script enforces the 10-post-per-channel queue cap, which both the pricing page and the support article state.

Scheduling and post fields used here are documented in [Posts & Scheduling](https://developers.buffer.com/guides/posts-and-scheduling.html) and the [`Post` type](https://developers.buffer.com/types/Post.html) (`externalLink` is the published URL).

## Secrets

Add these in the GitHub repo under **Settings > Secrets and variables > Actions > New repository secret**.

| Name | Value |
| --- | --- |
| `BUFFER_API_KEY` | Buffer personal API key |
| `BUFFER_CHANNEL_ID` | Buffer channel id for the X account |

No other secrets are required. Do not put either value in the repo, in `queue.csv`, or in a workflow file.

Until both secrets exist, the workflow logs a notice and exits successfully. It does not call Buffer.

The key needs `postsRead` and `postsWrite`. Choose a long expiration (up to 1 year). When it expires, the job fails until you replace the secret.

### Buffer API key

1. Open Buffer and click the profile icon, then **API**, or go to [publish.buffer.com/settings/api](https://publish.buffer.com/settings/api).
2. Open the **Personal Access** tab and click **+ New Key**.
3. Name it something like `kpop-linker`. Leave `postsRead` and `postsWrite` enabled.
4. Generate the key and copy it into the `BUFFER_API_KEY` secret.

Details: [How to create your Buffer API key](https://support.buffer.com/en-us/articles/how-to-create-your-buffer-api-key-ShIgYVwM6j) and [Authentication](https://developers.buffer.com/guides/authentication.html).

### Channel id

The id the API returns is the value to store. From a machine that already has the key in an env var (not from a file in this repo):

```bash
curl -s -X POST 'https://api.buffer.com' \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $BUFFER_API_KEY" \
  -d '{"query":"query { account { organizations { id name } } }"}'
```

Then list channels for that organization id:

```bash
curl -s -X POST 'https://api.buffer.com' \
  -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $BUFFER_API_KEY" \
  -d '{"query":"query { channels(input: { organizationId: \"YOUR_ORG_ID\" }) { id name service displayName } }"}'
```

Use the `id` whose `service` is `twitter`. That is Buffer's name for X. You can also open the channel in Buffer and copy the id from the page URL; confirm it matches the `id` from the query before saving `BUFFER_CHANNEL_ID`.

## Change how many posts go out

Edit the `env` block at the top of `.github/workflows/push.yml`:

```yaml
env:
  POSTS_PER_DAY: "3"
  POST_TIMES: "09:00,14:00,20:00"
  TIMEZONE: "America/New_York"
```

`POST_TIMES` is a comma-separated list of `HH:MM` values in `TIMEZONE`. Use 24-hour times. `config.py` holds the same defaults for a local run when those variables are unset. The daily job uses the workflow env, so change that file for the scheduled run.

`POSTS_PER_DAY` cannot raise Buffer's 10-post queue cap.

## Add rows

Append rows to `queue.csv` and commit them to `main`. Leave `sent_at` and `post_url` empty. Set `status` to `queued`.

```csv
video_url,video_id,artist,song,credit_handle,caption,status,sent_at,post_url
https://www.youtube.com/watch?v=OFFICIAL_ID,OFFICIAL_ID,Artist,Song Title,officialhandle,lowercase caption,queued,,
```

`video_id` is the id you use to keep the same video from being posted twice. For a YouTube link, the video id is a good value.

## One-post test

1. Put at least one real `queued` row in `queue.csv` on `main` (a link you are allowed to post).
2. Confirm `BUFFER_API_KEY` and `BUFFER_CHANNEL_ID` are set.
3. In GitHub, open **Actions → Push queue to Buffer → Run workflow**.
4. Set **limit** to `1`. Leave **dry run** off to create the post, or turn **dry run** on to print the text and time without creating it.
5. Run the workflow. One row should become `sent`, and the commit step pushes `queue.csv` back only if it changed.

`limit` replaces the daily cap for that run. It still will not exceed the 10 scheduled posts already allowed on the channel.

## Content rules

- Link only to the official artist or label YouTube video, or an official post on X.
- `credit_handle` is that official account.
- Captions are lowercase and deadpan.

## Local use

Python 3.12.

```bash
pip install -r requirements.txt
python -m unittest discover -s tests -v
```

A local preview that talks to Buffer only for reads:

```bash
export BUFFER_API_KEY="..."
export BUFFER_CHANNEL_ID="..."
python push_to_buffer.py --dry-run --limit 1
```

`--dry-run` prints the posts it would create and does not call Buffer's write API. If either variable is missing, the script prints a notice and exits 0 without calling Buffer.

If Buffer returns an error, the script exits 1 and the Actions job fails with that message.
