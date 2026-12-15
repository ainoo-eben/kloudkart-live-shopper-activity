"""Nana's category scoreboard, recounted from the event table.

The scoreboard is never added to. Each refresh recounts the affected windows
from activity.shopper_events, which already holds exactly one row per event,
and overwrites them with the absolute totals. So the scoreboard is exactly as
duplicate-safe as the event table, for any lateness and any re-send:

- a duplicate or re-uploaded row inserts no event, so it touches no window;
- a late event is inserted into the event table, so its own minute is recounted;
- a micro-batch re-run after a crash recounts to the same totals.

The same query rebuilds the whole scoreboard from history (rebuild_all), which
is how a change to the scoreboard's shape is shipped (runbook.md, Drill 2).
"""

from __future__ import annotations

import psycopg

# Window size. One minute matches Nana's "updating roughly every minute": each
# row is one minute of activity per category. Windows are aligned to the epoch
# origin below, so 10:00:00-10:01:00, 10:01:00-10:02:00, and so on, in UTC.
SCOREBOARD_WINDOW = "1 minute"
WINDOW_ORIGIN = "2000-01-01 00:00:00+00"

# The window an event belongs to, for use in SQL (needs the window parameters).
WINDOW_START_SQL = "date_bin(%(window)s::interval, event_time, %(origin)s::timestamptz)"

_RECOUNT_TEMPLATE = """
    INSERT INTO activity.category_scoreboard
        (category, window_start, window_end, view_count, cart_count, purchase_count)
    SELECT windows.category,
           windows.window_start,
           windows.window_start + %(window)s::interval,
           count(*) FILTER (WHERE events.event_type = 'view'),
           count(*) FILTER (WHERE events.event_type = 'add_to_cart'),
           count(*) FILTER (WHERE events.event_type = 'purchase')
    FROM ({windows}) AS windows
    JOIN activity.shopper_events AS events
      ON events.category = windows.category
     AND events.event_time >= windows.window_start
     AND events.event_time < windows.window_start + %(window)s::interval
    GROUP BY windows.category, windows.window_start
    ON CONFLICT (category, window_start) DO UPDATE SET
        view_count = EXCLUDED.view_count,
        cart_count = EXCLUDED.cart_count,
        purchase_count = EXCLUDED.purchase_count,
        updated_at = clock_timestamp()
    -- Leave unchanged windows untouched, so updated_at shows real changes only.
    WHERE (activity.category_scoreboard.view_count,
           activity.category_scoreboard.cart_count,
           activity.category_scoreboard.purchase_count)
          IS DISTINCT FROM (EXCLUDED.view_count, EXCLUDED.cart_count, EXCLUDED.purchase_count)
"""
_TOUCHED_WINDOWS = """
    SELECT DISTINCT category, window_start
    FROM unnest(%(categories)s::text[], %(window_starts)s::timestamptz[]) AS touched(category, window_start)
"""
_ALL_WINDOWS = f"""
    SELECT DISTINCT category, {WINDOW_START_SQL} AS window_start
    FROM activity.shopper_events
"""
RECOUNT_TOUCHED = _RECOUNT_TEMPLATE.format(windows=_TOUCHED_WINDOWS)
RECOUNT_ALL = _RECOUNT_TEMPLATE.format(windows=_ALL_WINDOWS)
WINDOW_PARAMS = {"window": SCOREBOARD_WINDOW, "origin": WINDOW_ORIGIN}


def refresh_windows(cursor: psycopg.Cursor, touched: set[tuple[str, object]]) -> int:
    """Recount the given (category, window_start) windows; return how many changed."""
    if not touched:
        return 0
    categories, window_starts = zip(*sorted(touched))
    cursor.execute(
        RECOUNT_TOUCHED,
        {**WINDOW_PARAMS, "categories": list(categories), "window_starts": list(window_starts)},
    )
    return cursor.rowcount


def rebuild_all(connection: psycopg.Connection) -> int:
    """Recount every window from the event table, in one transaction; return windows written."""
    with connection.transaction(), connection.cursor() as cursor:
        cursor.execute("TRUNCATE activity.category_scoreboard")
        cursor.execute(RECOUNT_ALL, WINDOW_PARAMS)
        return cursor.rowcount
