import pytest

import streaming_job as sj


def write(tmp_path, content):
    p = tmp_path / "part-00001.csv"
    p.write_text(content, encoding="utf-8")
    return p


GOOD_ROW = "d1,Aceh,short,1000,10000.5,20,5.5,Ayam"


def test_validate_file_valid(tmp_path):
    assert sj.validate_file(write(tmp_path, GOOD_ROW + "\n")) == (True, "")


@pytest.mark.parametrize("row,fragment", [
    ("d1,Aceh,short,1000,10000", "expected 8 columns"),
    ("d1,Aceh,short,abc,10000,20,5,Ayam", "non-numeric"),
    ("d1,Aceh,tiny,1000,10000,20,5,Ayam", "invalid distance_bin"),
    ("d1,Aceh,short,1000,10000,20,150,Ayam", "out of range"),
    ("d1,Aceh,short,1000,10000,20,-1,Ayam", "out of range"),
    (",Aceh,short,1000,10000,20,5,Ayam", "empty id"),
])
def test_validate_file_rejects(tmp_path, row, fragment):
    ok, reason = sj.validate_file(write(tmp_path, row + "\n"))
    assert not ok and fragment in reason


def test_validate_file_empty(tmp_path):
    assert sj.validate_file(write(tmp_path, "")) == (False, "empty_file")


def test_validate_file_missing(tmp_path):
    ok, reason = sj.validate_file(tmp_path / "nope.csv")
    assert not ok and reason.startswith("unreadable")


def test_extract_batch_id():
    assert sj.extract_batch_id("part-00007.csv") == 7
    assert sj.extract_batch_id("file:///x/y/part-00010.csv") == 10
    assert sj.extract_batch_id("other.csv") == 0
    assert sj.extract_batch_id(None) == 0


def stats(cost, cap=100.0):
    return {"avg_cost_per_portion_idr": cost, "avg_capacity_portions": cap, "avg_pc1": 0.5}


def apply(existing, cost, n, protein, batch_id):
    res = sj.merge_summary(existing, stats(cost), n, protein, batch_id)
    if res is None:
        return existing
    doc = dict(existing or {})
    doc.update(res)
    doc["processed_batch_ids"] = list(doc.get("processed_batch_ids", [])) + [batch_id]
    return doc


def test_merge_first_batch_creates_summary():
    res = sj.merge_summary(None, stats(100.0), 10, {"Ayam": 10}, 1)
    assert res["kitchen_count"] == 10
    assert res["avg_cost_per_portion_idr"] == 100.0
    assert res["protein_mix"] == {"Ayam": 10}


def test_merge_weighted_average_and_protein_sum():
    doc = apply(None, 100.0, 10, {"Ayam": 10}, 1)
    doc = apply(doc, 200.0, 30, {"Ayam": 5, "Ikan": 25}, 2)
    assert doc["kitchen_count"] == 40
    assert doc["avg_cost_per_portion_idr"] == 175.0
    assert doc["protein_mix"] == {"Ayam": 15, "Ikan": 25}


def test_merge_is_idempotent_for_seen_batch_id():
    doc = apply(None, 100.0, 10, {"Ayam": 10}, 1)
    assert sj.merge_summary(doc, stats(999.0), 50, {"Ayam": 50}, 1) is None
    assert apply(doc, 999.0, 50, {"Ayam": 50}, 1) == doc


def test_merge_late_arrival_order_gives_same_total():
    inputs = [(1, 100.0, 10, {"Ayam": 10}), (2, 200.0, 30, {"Ikan": 30}), (3, 300.0, 20, {"Ayam": 20})]
    in_order = None
    for b, c, n, p in inputs:
        in_order = apply(in_order, c, n, p, b)
    late = None
    for b, c, n, p in [inputs[0], inputs[2], inputs[1]]:
        late = apply(late, c, n, p, b)
    assert in_order["kitchen_count"] == late["kitchen_count"] == 60
    assert in_order["protein_mix"] == late["protein_mix"]
    assert in_order["avg_cost_per_portion_idr"] == pytest.approx(late["avg_cost_per_portion_idr"], abs=0.01)
