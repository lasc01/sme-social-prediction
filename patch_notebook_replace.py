# patch_notebook_replace.py
# Usage: python patch_notebook_replace.py
# Input:  EDA_instagram.ipynb
# Output: EDA_tiktok.ipynb  + EDA_tiktok_replacements.txt

import json
from pathlib import Path

SRC = Path("EDA_instagram.ipynb")
DST = Path("EDA_tiktok.ipynb")
REPORT = Path("EDA_tiktok_replacements.txt")

if not SRC.exists():
    raise FileNotFoundError(f"Not found: {SRC.resolve()}")

with SRC.open("r", encoding="utf-8") as f:
    nb = json.load(f)

def as_text(src):
    if isinstance(src, list):
        return "".join(src)
    return src if isinstance(src, str) else ""

def to_lines(s):
    return s.splitlines(keepends=True)

targets = [
    ("ig_posts_clean",  "tt_posts_clean"),
    ("ig_posts_model",  "tt_posts_model"),
]

changed_cells = 0
total_repl = 0
details = []

for idx, cell in enumerate(nb.get("cells", [])):
    if cell.get("cell_type") not in ("code", "markdown"):
        continue
    text = as_text(cell.get("source", ""))
    local = 0
    for old, new in targets:
        count = text.count(old)
        if count:
            text = text.replace(old, new)
            total_repl += count
            local += count
    if local:
        cell["source"] = to_lines(text)
        changed_cells += 1
        details.append((idx, cell.get("cell_type"), local))

with DST.open("w", encoding="utf-8") as f:
    json.dump(nb, f, ensure_ascii=False, indent=2)

with REPORT.open("w", encoding="utf-8") as f:
    f.write(f"Cells modified: {changed_cells}\nTotal replacements: {total_repl}\n")
    for i, t, c in details:
        f.write(f"{i},{t},{c}\n")

print("Wrote:", DST.name)
print("Report:", REPORT.name)
