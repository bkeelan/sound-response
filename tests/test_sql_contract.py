"""The data contract (docs/data-model.md) and the CREATE TABLE statements in sql/ must agree.
Seed of the DRILL-invariant test: later tickets add derived tables and they are held to it here."""

import re
from pathlib import Path

from scripts import exposure, setup_rtce

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "terraform" / "sound-response" / "sql"
MODEL = (ROOT / "docs" / "data-model.md").read_text(encoding="utf-8")
CREATE = re.compile(
    r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?(\w+)`?\s*\((.*)\)\s*(?:DISTRIBUTED.*?)?WITH\s*\((.*?)\)\s*;",
    re.S | re.I,
)
# Materialized tables: the column list, then WITH (...), then START_MODE / AS before the query.
MATERIALIZED = re.compile(
    r"CREATE\s+OR\s+ALTER\s+MATERIALIZED\s+TABLE\s+`?(\w+)`?\s*\((.*?)\)\s*DISTRIBUTED.*?WITH\s*\((.*?)\)\s*START_MODE",
    re.S | re.I,
)


def _tables() -> dict[str, tuple[str, str]]:
    found = {}
    for path in sorted(SQL_DIR.glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        declared = CREATE.findall(text) + MATERIALIZED.findall(text)
        for name, columns, options in declared:
            found[name] = (columns, options)
        # An INSERT statement (30) declares no table.
        assert declared or re.search(r"^INSERT\s+INTO", text, re.M), (
            f"{path.name} has nothing the contract test can parse"
        )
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


def test_every_derived_table_in_sql_is_a_model_table_with_drill_columns():
    derived = set(_model_tables("Derived tables (Flink)"))
    present = {n for n in _tables() if n in derived}
    # Flink-built tables arrive ticket by ticket; the ones shipped so far must be found by the parser.
    assert {"facility_exposure", "facility_state", "zone_impact"} <= present
    for name in present:
        columns = _tables()[name][0]
        assert _has_column(columns, "source") and _has_column(columns, "is_drill"), name


def test_derived_columns_listed_in_the_model_exist_in_sql():
    section = MODEL.split("## Derived tables (Flink)", 1)[1].split("\n## ", 1)[0]
    for name in ("facility_exposure", "facility_state", "zone_impact"):
        row = next(line for line in section.splitlines() if line.startswith(f"| `{name}` |"))
        for column in re.findall(r"`(\w+)`", row.split("|")[4]):
            if column in ("NONE", "LOW", "HIGH", "OK", "WATCH"):
                continue
            assert _has_column(_tables()[name][0], column), f"{name}.{column}"


def test_exposure_constant_and_earth_radius_match_scripts_exposure():
    sql = (SQL_DIR / "31-facility-exposure.sql").read_text(encoding="utf-8")
    sql_constants = set(re.findall(r"0\.5 \* magnitude - ([\d.]+)", sql))
    py_constant = re.search(
        r"0\.5 \* magnitude - ([\d.]+)", (ROOT / "scripts" / "exposure.py").read_text(encoding="utf-8")
    )
    assert py_constant and sql_constants == {py_constant.group(1)}
    assert exposure.exposure_radius_km(6.1) == 10 ** (0.5 * 6.1 - float(py_constant.group(1)))
    assert "1.55" in MODEL
    assert re.search(r"2 \* ([\d.]+) \* ASIN", sql).group(1) == str(exposure.EARTH_RADIUS_KM)


def test_lightning_newest_first_matches_terraform_outputs():
    outputs = (ROOT / "terraform" / "sound-response" / "outputs.tf").read_text(encoding="utf-8")
    block = re.search(r'output "newest_first_topics" \{\s*value\s*=\s*\[(.*?)\]', outputs, re.S).group(1)
    assert set(re.findall(r'"(\w+)"', block)) == set(setup_rtce.NEWEST_FIRST)
    main = (ROOT / "terraform" / "sound-response" / "main.tf").read_text(encoding="utf-8")
    for topic in ("facility_state", "zone_impact"):
        assert re.search(rf"^\s+{topic}\s+= \"", main, re.M), topic
