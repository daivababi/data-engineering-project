# Ridango MongoDB seed fixture

`ridango_poll_events_2026-11-16T1200-1300_tallinn.ndjson.gz` contains 180
unaltered raw `tartu_bus.ridango_poll_events` documents whose `started_at` is
from 2026-11-16 12:00:00 (inclusive) to 13:00:00 (exclusive), Europe/Tallinn.
All records have `status: "success"`.

The Compose default `STOP_RADIUS_METERS` is 25 metres. Keep that value
consistent with the implementation report when reproducing this fixture.

The file is line-delimited MongoDB Extended JSON produced by `mongoexport` and
is loaded by the `mongo-seed` Compose service. Its SHA-256 is:

```text
dac8daf982de1bf73496b02da76bf83797b4912d36ef46ed207b008554973823
```

The matching GTFS feed must be loaded and dbt dimensions built before this
fixture is cleaned into PostgreSQL observations.

The MongoDB documents do not contain a GTFS `file_version`. For this fixture,
use the checked-in `data/raw` GTFS feed, whose `ingest_gtfs` content version is:

```text
manual-fb0e3f789d48ebbba35e52441c6b81c1681b88983b2c7c220674cf691cc3a3bc
```

All 109 distinct GTFS trip IDs referenced by the fixture are present in that
feed's `trips.txt`. Do not substitute a newer downloaded feed: its trip IDs
may not match this historical fixture. If `data/raw` changes, recalculate its
content version and verify the fixture's trip IDs before using it.

When explicitly run with the `demo` profile, the one-shot `mongo-seed` service
imports this file only when the configured collection is empty. Existing
collections are left unchanged.
