import json
import subprocess
import sys
from pathlib import Path

PIPELINE_DIR = Path(__file__).resolve().parent.parent

# distribution_id,province,distance_bin,capacity,cost,transit,distance,protein_type
GOOD = [
    "d1,Aceh,short,1000,10000,20,5,Ayam",
    "d2,Aceh,short,2000,12000,40,15,Ayam",
    "d3,Aceh,short,3000,14000,60,25,Ikan",
    "d4,Bali,long,500,20000,90,60,Telur",
]
BAD = [
    "d5,Aceh,short,1000,10000",              # jumlah kolom salah
    "d6,Aceh,short,abc,10000,20,5,Ayam",     # non-numerik
]


def run(script, stdin):
    proc = subprocess.run(
        [sys.executable, str(PIPELINE_DIR / script)],
        input=stdin, capture_output=True, text=True, check=True,
    )
    return proc.stdout, proc.stderr


def test_mapper_emits_key_and_skips_bad_lines():
    out, err = run("mapper.py", "\n".join(GOOD + BAD) + "\n")
    lines = out.strip().splitlines()
    assert len(lines) == len(GOOD)
    assert lines[0] == "Aceh|short\t1\t1000\t10000\t20\t5\tAyam"
    assert err.count("Skipping malformed") == len(BAD)


def test_reducer_aggregates_sorted_input():
    mapped, _ = run("mapper.py", "\n".join(GOOD) + "\n")
    sorted_input = "\n".join(sorted(mapped.strip().splitlines())) + "\n"
    out, _ = run("reducer.py", sorted_input)
    result = {}
    for line in out.strip().splitlines():
        key, payload = line.split("\t")
        result[key] = json.loads(payload)

    assert set(result) == {"Aceh|short", "Bali|long"}
    aceh = result["Aceh|short"]
    assert aceh["kitchen_count"] == 3
    assert aceh["avg_capacity_portions"] == 2000
    assert aceh["avg_cost_per_portion_idr"] == 12000
    assert aceh["avg_transit_minutes"] == 40
    assert aceh["avg_distance_km"] == 15
    # protein_mix berisi jumlah, bukan rata-rata
    assert aceh["protein_mix"] == {"Ayam": 2, "Ikan": 1}
    assert result["Bali|long"]["protein_mix"] == {"Telur": 1}


def test_reducer_skips_malformed_input():
    out, err = run("reducer.py", "bukan-baris-valid\nAceh|short\t1\t1\t2\t3\t4\tAyam\n")
    assert "Skipping malformed" in err
    assert json.loads(out.strip().split("\t")[1])["kitchen_count"] == 1
