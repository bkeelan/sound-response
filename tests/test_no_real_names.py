"""E1-1: no real institution names in data/facilities.csv, and every row is flagged fictional."""

import csv
from pathlib import Path

CSV = Path(__file__).resolve().parent.parent / "data" / "facilities.csv"

# Written from the author's own knowledge with no web access, so it is illustrative, not exhaustive: it catches the
# obvious real names, not every one.
# Tokens are distinctive phrases or unusual words, matched case-insensitively as substrings. Generic words that
# fictional names legitimately use ("Lincoln", "Central", "Pacific", "Olympic", "Madrona") are deliberately absent: a
# bare one would false-positive on invented names and train people to ignore the test.
REAL_INSTITUTION_TOKENS = [
    # hospitals and medical centres
    "harborview", "swedish medical", "virginia mason", "overlake", "evergreenhealth", "valley medical center",
    "seattle children", "uw medical", "northwest hospital", "providence", "multicare", "tacoma general",
    "mary bridge", "st. joseph medical", "st joseph medical", "st. clare", "st clare", "madigan", "good samaritan",
    "capital medical center", "harrison medical", "naval hospital bremerton", "united general", "kaiser permanente",
    "group health", "fred hutch", "seattle cancer care", "neighborcare", "sea mar", "highline medical",
    "st. francis hospital", "st francis hospital", "franciscan",
    # school districts, high schools, universities and colleges
    "seattle public schools", "bellevue school district", "tacoma public schools", "north thurston", "olympia school",
    "bremerton school", "north kitsap", "south kitsap", "central kitsap", "bainbridge island school", "lake washington",
    "northshore", "kent school", "federal way", "puyallup", "clover park", "franklin pierce", "bethel school",
    "garfield high", "ballard high", "roosevelt high", "franklin high", "cleveland high", "rainier beach high",
    "lincoln high", "stadium high", "wilson high", "foss high", "olympia high", "capital high", "bremerton high",
    "university of washington", "seattle university", "seattle pacific", "university of puget sound",
    "pacific lutheran", "evergreen state", "saint martin's", "st. martin's", "green river college", "bellevue college",
    "tacoma community college", "south puget sound community", "olympic college", "highline college",
    "shoreline community", "seattle central college", "north seattle college", "south seattle college", "bastyr",
    "city university of seattle",
    # military installations
    "joint base lewis", "fort lewis", "mcchord", "naval base kitsap", "bangor", "puget sound naval shipyard",
    "bremerton naval", "naval station everett", "fort lawton", "camp murray",
    # named bridges and roads
    "tacoma narrows", "evergreen point", "lacey v. murrow", "murrow", "aurora bridge", "george washington memorial",
    "montlake", "ballard bridge", "fremont bridge", "university bridge", "west seattle bridge", "south park bridge",
    "sr 520", "sr-520", "hood canal bridge", "agate pass", "manette bridge", "fauntleroy", "sound transit", "wsdot",
    "washington state ferries",
    # utilities and agencies
    "puget sound energy", "seattle city light", "tacoma power", "tacoma public utilities", "seattle public utilities",
    "bonneville", "king county metro", "pierce transit", "kitsap transit", "intercity transit", "centurylink",
    "comcast", "t-mobile", "fema", "red cross",
]  # fmt: skip
# Free-text columns only; `county` legitimately holds real county names.
FREE_TEXT_COLUMNS = ("name",)


def test_no_real_institution_names_and_all_rows_fictional():
    with CSV.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    hits = [
        (row["facility_id"], column, token)
        for row in rows
        for column in FREE_TEXT_COLUMNS
        for token in REAL_INSTITUTION_TOKENS
        if token in row[column].lower()
    ]
    assert not hits, f"real institution names in data/facilities.csv: {hits}"
    assert all(row["is_fictional"].strip().lower() == "true" for row in rows)
