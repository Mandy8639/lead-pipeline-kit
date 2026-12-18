"""Generate docs/snapshot.json and docs/index.html from the frozen dataset.

The dashboard is fully static. Numbers are rendered into the HTML at build
time and the same numbers ship in snapshot.json, so the served page contains
real data with no backend. Run the verify step before writing anything.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lead_pipeline import build_report, verify_report  # noqa: E402


def esc(text):
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def main():
    report = build_report()
    verify_report(report)
    snapshot = {k: v for k, v in report.items() if k != "leads"}
    snapshot["leads"] = [
        {
            "lead_id": r["lead_id"],
            "company": r["company"],
            "person": r["person"],
            "role": r["role"],
            "email": r["email"],
            "score": r["score"],
            "score_reasons": r["score_reasons"],
            "enriched": r["enriched"],
            "provenance": r["provenance"],
            "outbound_status": r["outbound_status"],
            "outbound_reason": r["outbound_reason"],
            "first_line": (r["draft"] or {}).get("first_line"),
        }
        for r in report["leads"]
    ]
    docs = ROOT / "docs"
    docs.mkdir(exist_ok=True)
    (docs / "snapshot.json").write_text(json.dumps(snapshot, indent=2), encoding="utf-8")

    hr = snapshot["enrichment_hit_rate"]
    rows = "\n".join(
        f"<tr><td>{esc(r['company'])}</td><td>{esc(r['person'])}</td>"
        f"<td>{esc(r['role'] or 'missing')}</td><td>{r['score']}</td>"
        f"<td>{esc(r['enriched'].get('industry') or 'miss')}</td>"
        f"<td>{esc(r['outbound_status'])}</td></tr>"
        for r in snapshot["leads"]
    )
    hit_rows = "\n".join(
        f"<tr><td>{esc(f)}</td><td>{v['hits']} of {v['total']}</td><td>{v['rate']:.0%}</td></tr>"
        for f, v in hr.items()
    )
    drafts = "\n".join(
        f"<li><strong>{esc(r['company'])}:</strong> {esc(r['first_line'])}</li>"
        for r in snapshot["leads"] if r["first_line"]
    )
    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Lead Pipeline Kit</title>
<link rel="stylesheet" href="./style.css">
</head>
<body>
<header><h1>Lead Pipeline Kit</h1>
<p>Enrichment waterfall, idempotent dedup, scored leads, outbound drafts behind a human gate. Frozen synthetic data only. Nothing is sent.</p></header>
<main>
<section class="cards">
<div class="card"><span class="num">{snapshot['total_raw_leads']}</span><span>raw leads</span></div>
<div class="card"><span class="num">{snapshot['unique_leads']}</span><span>unique leads</span></div>
<div class="card"><span class="num">{snapshot['duplicates_merged']}</span><span>duplicates merged</span></div>
<div class="card"><span class="num">{snapshot['outbound_ready']}</span><span>outbound ready</span></div>
<div class="card"><span class="num">{snapshot['outbound_blocked']}</span><span>outbound blocked</span></div>
<div class="card"><span class="num">{snapshot['outbound_hold']}</span><span>outbound on hold</span></div>
</section>
<section><h2>Score distribution</h2>
<p>70 to 100: {snapshot['score_distribution']['70_to_100']} leads. 40 to 69: {snapshot['score_distribution']['40_to_69']} leads. 0 to 39: {snapshot['score_distribution']['0_to_39']} leads.</p></section>
<section><h2>Enrichment hit rate by field</h2>
<table><thead><tr><th>Field</th><th>Hits</th><th>Rate</th></tr></thead><tbody>
{hit_rows}
</tbody></table></section>
<section><h2>Leads, scored</h2>
<table><thead><tr><th>Company</th><th>Person</th><th>Role</th><th>Score</th><th>Industry</th><th>Outbound</th></tr></thead><tbody>
{rows}
</tbody></table></section>
<section><h2>Outbound drafts, first lines (drafts only, never sent)</h2>
<ul>
{drafts}
</ul></section>
<section><h2>Data</h2><p>Full frozen snapshot: <a href="./snapshot.json">snapshot.json</a></p></section>
</main>
<footer><p>Synthetic and frozen data only. Enrichment is simulated from local lookup tables. No real provider, person, or company was used.</p></footer>
</body>
</html>
"""
    (docs / "index.html").write_text(html, encoding="utf-8")
    print(f"snapshot verified: {snapshot['unique_leads']} unique leads, "
          f"{snapshot['outbound_ready']} outbound ready")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
