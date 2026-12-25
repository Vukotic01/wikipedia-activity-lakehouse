"""Generate the CI sample in dbt/wiki_lakehouse/fixtures/ from SYNTHETIC events.

The events go through the real Spark transformations, so the fixtures also prove that Spark's
output matches what dbt expects. Run from the repo root: `make fixtures`.
"""

from __future__ import annotations

import json
import os
import random
import shutil
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT / "spark" / "jobs"))
os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession  # noqa: E402

from lib.parse import parse_events, valid_events  # noqa: E402
from lib.schemas import BRONZE_SCHEMA  # noqa: E402
from lib.transform import finalize, to_silver  # noqa: E402

OUT = ROOT / "dbt" / "wiki_lakehouse" / "fixtures"
FIRST_DAY = datetime(2026, 12, 20, tzinfo=UTC)
EVENTS = 6000
DUPLICATES = 60
WIKIS = [
    ("enwiki", "en.wikipedia.org", 40),
    ("wikidatawiki", "www.wikidata.org", 25),
    ("dewiki", "de.wikipedia.org", 12),
    ("srwiki", "sr.wikipedia.org", 10),
    ("commonswiki", "commons.wikimedia.org", 8),
    ("enwiktionary", "en.wiktionary.org", 5),
]
HUMANS = [f"Editor{n}" for n in range(200)]
BOTS = [f"Helper{n}Bot" for n in range(8)]


def make_event(rng: random.Random, number: int) -> dict:
    wiki, domain, _ = rng.choices(WIKIS, [w[2] for w in WIKIS])[0]
    moment = FIRST_DAY + timedelta(seconds=rng.randrange(3 * 86_400))
    kind = rng.choices(["edit", "new", "categorize", "log"], [75, 6, 13, 6])[0]
    who = rng.random()
    if who < 0.3:
        user = rng.choice(BOTS)
    elif who < 0.9:
        user = rng.choice(HUMANS)
    elif who < 0.98:
        user = f"~2026-{rng.randrange(1000, 1400)}-{rng.randrange(10)}"
    else:
        user = f"198.51.100.{rng.randrange(1, 40)}"  # TEST-NET-2: documentation addresses
    event = {
        "meta": {
            "id": f"fixture-{number:05d}",
            "dt": moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "domain": domain,
        },
        "wiki": wiki,
        "type": kind,
        "namespace": 0 if rng.random() < 0.7 else rng.choice([1, 3, 4, 14]),
        "title": f"Article {min(int(rng.paretovariate(0.7)), 900)}",
        "user": user,
        "bot": who < 0.3,
        "comment": rng.choice(["typo", "add source", "copyedit", "update"]),
    }
    if kind in ("edit", "new"):
        old = rng.randrange(500, 60_000)
        delta = int(rng.gauss(20, 400))
        event["minor"] = rng.random() < 0.2
        event["length"] = {"old": old, "new": max(0, old + delta)}
        event["revision"] = {"old": number - 1, "new": number}
        if kind == "new":  # a new page has no previous version
            del event["length"]["old"], event["revision"]["old"]
        if kind == "edit" and rng.random() < 0.06:
            event["comment"] = "Reverted edits by [[User:Example]]"
    return event


def main() -> None:
    rng = random.Random(42)
    events = [make_event(rng, n) for n in range(EVENTS)]
    for n in range(6):  # one guaranteed edit war
        war = make_event(rng, EVENTS + n)
        war["meta"]["dt"] = f"2026-12-21T1{n}:00:00Z"
        war.update(wiki="srwiki", type="edit", namespace=0, title="Edit war", comment="rv")
        war["meta"]["domain"] = "sr.wikipedia.org"
        events.append(war)
    events += rng.sample(events, DUPLICATES)

    rows = []
    for offset, event in enumerate(events):
        at = datetime.fromisoformat(event["meta"]["dt"]) + timedelta(seconds=5)
        rows.append(
            (json.dumps(event), event["wiki"], "fixture", 0, offset, at, at, at.date(), at.hour)
        )

    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    bronze = spark.createDataFrame(rows, BRONZE_SCHEMA)
    # No dedup here on purpose: the sample imitates a streaming preview with repeated events.
    silver = finalize(to_silver(valid_events(parse_events(bronze)), "fixture-salt"))
    shutil.rmtree(OUT, ignore_errors=True)
    (
        silver.repartition(1)
        .sortWithinPartitions("event_date", "wiki", "event_ts")
        .write.partitionBy("event_date")
        .parquet(str(OUT))
    )
    spark.stop()
    for junk in [*OUT.rglob("*.crc"), OUT / "_SUCCESS"]:
        junk.unlink()


if __name__ == "__main__":
    main()
