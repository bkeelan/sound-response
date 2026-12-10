"""The data contract (docs/data-model.md) and the CREATE TABLE statements in sql/ must agree.
Seed of the DRILL-invariant test: later tickets add derived tables and they are held to it here."""

import re
from pathlib import Path

from scripts import setup_rtce

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "terraform" / "sound-response" / "sql"
MODEL = (ROOT / "docs" / "data-model.md").read_text(encoding="utf-8")
CREATE = re.compile(
    r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?(\w+)`?\s*\((.*)\)\s*(?:DISTRIBUTED.*?)?WITH\s*\((.*?)\)\s*;",
    re.S | re.I,
)


def _tables() -> dict[str, tuple[str, str]]:
    found = {}
    for path in sorted(SQL_DIR.glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        for name, columns, options in CREATE.findall(text):
            found[name] = (columns, options)
        assert CREATE.search(text), f"{path.name} has no CREATE TABLE the contract test can parse"
    return found


def _model_tables(heading: str) -> list[str]:
    """First-column topic names of the markdown table under a `## heading`."""
    section = MODEL.split(f"## {heading}", 1)[1].split("\n## ", 1)[0]
    return re.findall(r"^\| `(\w+)` \|", section, re.M)


def _has_column(columns: str, name: str) -> bool:
    return re.search(rf"^\s*`?{name}`?\s+\w", columns, re.M) is not None


def test_every_table_uses_raw_keys_and_registry_values():
    for name, (_, options) in _tables().items():
        assert "'key.format' = 'raw'" in options, name
        assert "'value.format' = 'avro-registry'" in options, name


def test_drill_columns_on_hazard_events_and_derived_tables():
    tables = _tables()
    required = {"hazard_events", *_model_tables("Derived tables (Flink)")}
    for name in required & tables.keys():  # derived tables arrive with later tickets
        columns = tables[name][0]
        assert _has_column(columns, "source") and _has_column(columns, "is_drill"), name
    assert "hazard_events" in tables
    assert re.search(r"source\s+STRING\s+NOT NULL", tables["hazard_events"][0])
    assert re.search(r"is_drill\s+BOOLEAN\s+NOT NULL", tables["hazard_events"][0])


def test_source_topics_match_the_data_model():
    assert set(_model_tables("Source topics")) == {n for n in _tables() if n in _model_tables("Source topics")}
    sql_sources = {p.stem.split("-", 2)[2].replace("-", "_") for p in SQL_DIR.glob("2*-source-*.sql")}
    assert sql_sources == set(_model_tables("Source topics"))


def test_changelog_mode_follows_the_primary_key():
    for name, (columns, options) in _tables().items():
        upsert = "PRIMARY KEY" in columns
        assert f"'changelog.mode' = '{'upsert' if upsert else 'append'}'" in options, name


def test_newest_first_topics_are_versioned_upserts_with_as_of():
    tables = _tables()
    for topic, column in setup_rtce.NEWEST_FIRST.items():
        assert "PRIMARY KEY" in tables[topic][0] and _has_column(tables[topic][0], column), topic
