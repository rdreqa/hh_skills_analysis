import csv
import json

from .common import RESULTS, log, save


def load_csv(name):
    with (RESULTS / name).open(newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def main():
    summary = json.loads((RESULTS / "long-summary.json").read_text())
    reference = {row["vacancy_id"]: row for row in load_csv("format-reference.csv")}
    benchmark = load_csv("long-descriptions.csv")
    if len(reference) != len(benchmark) or set(reference) != {row["vacancy_id"] for row in benchmark}:
        raise ValueError("The reference annotations differ from the benchmark selection")
    disagreements = []
    whole_matches, chunk_matches = 0, 0
    for row in benchmark:
        expected = reference[row["vacancy_id"]]["reference_format"]
        whole_matches += row["whole_format"] == expected
        chunk_matches += row["chunk_format"] == expected
        if row["whole_format"] != row["chunk_format"]:
            disagreements.append({"vacancy_id": row["vacancy_id"], "whole": row["whole_format"],
                                  "chunks": row["chunk_format"], "reference": expected})
    if len(disagreements) != summary["changed"]:
        raise ValueError("Benchmark disagreement count is inconsistent")
    summary.update(whole_reference_matches=whole_matches, chunks_reference_matches=chunk_matches,
                   disagreements=disagreements, chosen_mode="chunks" if chunk_matches > whole_matches else "whole")
    save(RESULTS / "format-assessment.json", summary)
    log("format_assessment_complete", **summary)


if __name__ == "__main__":
    main()
