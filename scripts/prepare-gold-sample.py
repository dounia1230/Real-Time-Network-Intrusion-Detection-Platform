"""Extract a bounded real-IP sample from the existing 20 February CSV for the demo."""
from pathlib import Path


source = next(Path("data").glob("*20-02*.csv"))
destination = Path("data/gold-demo") / source.name
destination.parent.mkdir(exist_ok=True)
count = 0
with source.open("rb", buffering=1 << 20) as reader, destination.open("wb") as writer:
    header = reader.readline()
    writer.write(header)
    columns = header.count(b",")
    for index, row in enumerate(reader):
        if index >= 100_000:
            break
        if index % 50 == 0 and row.count(b",") == columns and row.rsplit(b",", 1)[-1].strip() != b"Label":
            writer.write(row)
            count += 1
print(f"{count} source rows copied to {destination}")
