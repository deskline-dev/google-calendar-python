"""Quickstart: list calendars from a connected Google Calendar account.

Run with DESKLINE_API_KEY set and an end user ID:
    python examples/quickstart.py cons_...
"""

import sys

from deskline_google_calendar import DesklineGoogleCalendarClient


def main() -> None:
    client = DesklineGoogleCalendarClient()
    api = client.for_consumer(sys.argv[1])
    for record in api.iterate_calendars(limit=50):
        print(record["id"])


if __name__ == "__main__":
    main()
