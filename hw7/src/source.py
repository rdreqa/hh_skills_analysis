import json
import re
from collections import Counter
from html.parser import HTMLParser

from hw6.src.storage import Storage

from .common import RESULTS, RUNTIME, SAMPLE_SIZE, log, save


class TextParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag in {"p", "li", "br", "div", "ul", "ol", "h2", "h3", "h4"}:
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if tag in {"p", "li", "div", "ul", "ol", "h2", "h3", "h4"}:
            self.parts.append("\n")

    def handle_data(self, data):
        self.parts.append(data)


def plain_text(description):
    parser = TextParser()
    parser.feed(description)
    parser.close()
    return "\n".join(line for raw in "".join(parser.parts).splitlines()
                     if (line := re.sub(r"\s+", " ", raw).strip()))


def prepare():
    storage = Storage()
    silver = storage.open_table("silver")
    bronze = storage.open_table("bronze_hw3")
    candidates = silver.scan(selected_fields=("vacancy_id", "published_at", "title", "role_ids")).to_arrow().to_pylist()
    source = bronze.scan(selected_fields=("vacancy_id", "description")).to_arrow()
    ids = {row["vacancy_id"] for row in candidates}
    if len(ids) != len(candidates) or any(row["published_at"] is None or "160" not in row["role_ids"] for row in candidates):
        raise ValueError("Silver contains an invalid date, role or repeated vacancy ID")
    descriptions = {}
    for raw_id, raw_bronze_description in zip(source["vacancy_id"].to_pylist(), source["description"].to_pylist(), strict=True):
        vacancy_id = int(json.loads(raw_id))
        if vacancy_id not in ids:
            continue
        description = json.loads(raw_bronze_description) if raw_bronze_description else None
        if vacancy_id in descriptions or not isinstance(description, str) or not description.strip():
            raise ValueError(f"Missing, invalid or ambiguous description for {vacancy_id}")
        descriptions[vacancy_id] = description
    if set(descriptions) != ids:
        raise ValueError("The Silver-to-Bronze lookup changed the DevOps cohort")

    candidates.sort(key=lambda row: (row["published_at"], row["vacancy_id"]), reverse=True)
    exact = set()
    deduplicated = []
    dropped = []
    for row in candidates:
        vacancy_id = row["vacancy_id"]
        raw = descriptions[vacancy_id]
        if raw in exact:
            dropped.append(vacancy_id)
            continue
        exact.add(raw)
        deduplicated.append({"vacancy_id": vacancy_id, "name": row["title"], "description": raw,
                             "published_at": row["published_at"].isoformat()})

    batch = deduplicated[:SAMPLE_SIZE]
    if len(batch) != SAMPLE_SIZE:
        raise ValueError(f"Only {len(batch)} unique descriptions, need {SAMPLE_SIZE}")
    save(RUNTIME / "batch.json", batch)
    summary = {
        "silver_location": silver.location(), "silver_snapshot": silver.current_snapshot().snapshot_id,
        "description_location": bronze.location(), "description_snapshot": bronze.current_snapshot().snapshot_id,
        "silver_rows": len(candidates), "description_join_rows": len(descriptions),
        "exact_duplicates_removed": len(dropped), "dropped_ids": dropped,
        "unique_descriptions": len(deduplicated), "selected": len(batch),
        "first": {key: batch[0][key] for key in ("vacancy_id", "published_at")},
        "last": {key: batch[-1][key] for key in ("vacancy_id", "published_at")},
        "publication_dates": dict(Counter(row["published_at"] for row in batch)),
        "selected_order": [row["vacancy_id"] for row in batch],
    }
    save(RESULTS / "selection.json", summary)
    log("selection", **{key: summary[key] for key in (
        "silver_rows", "description_join_rows", "exact_duplicates_removed", "unique_descriptions",
        "selected", "first", "last")})


if __name__ == "__main__":
    prepare()
