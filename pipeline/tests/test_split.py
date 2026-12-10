import split_batch_stream as sp

LINES = [f"id{i},Aceh,short,1000,10000,20,5,Ayam" for i in range(25)]


def test_deterministic_key_is_stable_and_order_independent():
    assert sp.deterministic_key(LINES[0]) == sp.deterministic_key(LINES[0])
    a = sorted(LINES, key=sp.deterministic_key)
    b = sorted(reversed(LINES), key=sp.deterministic_key)
    assert a == b
    assert sp.deterministic_key(LINES[0]) != sp.deterministic_key(LINES[1])


def test_write_chunks_sizes_and_names(tmp_path):
    paths = sp.write_chunks(LINES, 4, tmp_path, start_idx=1)
    assert [p.name for p in paths] == ["part-00001.csv", "part-00002.csv", "part-00003.csv", "part-00004.csv"]
    sizes = [len(p.read_text().splitlines()) for p in paths]
    assert sizes == [7, 7, 7, 4]
    assert sum(sizes) == len(LINES)


def test_write_chunks_same_result_twice(tmp_path):
    first = [p.read_text() for p in sp.write_chunks(LINES, 3, tmp_path / "a", 0)]
    second = [p.read_text() for p in sp.write_chunks(LINES, 3, tmp_path / "b", 0)]
    assert first == second
