"""Defaults for the daily Buffer push.

The GitHub Actions workflow sets the same POSTS_PER_DAY, POST_TIMES, and
TIMEZONE values in its top-level env block. Env vars win over these defaults,
which is what a local run and the daily job both use.
"""

# How many new posts one calendar day (in TIMEZONE) may add.
POSTS_PER_DAY = 3

# Clock times in TIMEZONE. The next open times receive the posts.
POST_TIMES = ("09:00", "14:00", "20:00")

TIMEZONE = "America/New_York"

# A slot must be at least this many minutes in the future.
MIN_LEAD_MINUTES = 15

# How far ahead to look for an open clock time.
HORIZON_DAYS = 120

# Buffer Free plan: 10 scheduled posts stored per channel at a time.
# https://buffer.com/pricing
# https://support.buffer.com/en-us/articles/how-many-posts-can-i-schedule-in-advance-Kmy2IEecqm
FREE_QUEUE_LIMIT = 10
