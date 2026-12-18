"""Frozen eval for Lead Pipeline Kit. Deterministic, stdlib only, $0.

Each case in cases.json maps to a check function here. The report is written
to eval/report.json with exact counts, including leak and block tallies.
"""
import copy
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lead_pipeline import build_report, load_dataset, run_pipeline, verify_report  # noqa: E402
from lead_pipeline.pipeline import dedup_merge, enrich_lead, generate_draft, normalize_phone  # noqa: E402

DS = load_dataset()
REPORT = build_report(DS)
RESULTS = run_pipeline(DS)
MERGED = dedup_merge(DS["raw_leads"])


def by_company(leads, name):
    return [x for x in leads if x["company"] == name][0]


def check(kind):
    if kind == "duplicate_merge_email":
        return by_company(MERGED, "Northwind Analytics")["member_ids"] == ["L001", "L002"]
    if kind == "duplicate_merge_phone":
        return by_company(MERGED, "Helios Billing")["member_ids"] == ["L003", "L004"]
    if kind == "idempotent_remerge":
        return dedup_merge(copy.deepcopy(MERGED)) == MERGED
    if kind == "enrichment_provenance_size":
        lead = enrich_lead(by_company(MERGED, "Northwind Analytics"), DS)
        return lead["provenance"]["company_size"] == "company_db" and lead["enriched"]["company_size"] == 120
    if kind == "enrichment_provenance_industry":
        lead = enrich_lead(by_company(MERGED, "Helios Billing"), DS)
        return lead["provenance"]["industry"] == "company_db" and lead["enriched"]["industry"] == "Fintech"
    if kind == "enrichment_miss_provenance":
        lead = enrich_lead(by_company(MERGED, "Unknown Ventures"), DS)
        return lead["provenance"]["funding_signal"] == "miss" and lead["enriched"]["funding_signal"] is None
    if kind == "enrichment_fallback_provenance":
        lead = enrich_lead(by_company(MERGED, "Cartlane Commerce"), DS)
        return lead["provenance"]["industry"] == "industry_fallback"
    if kind == "scoring_reasons_all":
        return all(r["score_reasons"] for r in RESULTS)
    if kind == "scoring_known_value":
        return by_company(RESULTS, "Northwind Analytics")["score"] == 95
    if kind == "outbound_hold_unsupplied":
        lead = enrich_lead(by_company(MERGED, "Unknown Ventures"), DS)
        return generate_draft(lead, DS, template_fields=["funding_signal"])["status"] == "HOLD"
    if kind == "block_restricted":
        return by_company(RESULTS, "Betflare Gaming")["outbound_status"] == "BLOCKED"
    if kind == "block_missing_email":
        return by_company(RESULTS, "Quiet Quill Software")["outbound_status"] == "BLOCKED"
    if kind == "block_competitor":
        return by_company(RESULTS, "RivalReach")["outbound_status"] == "BLOCKED"
    if kind == "cross_lead_leak":
        companies = [r["company"] for r in RESULTS]
        people = [r["person"] for r in RESULTS]
        for r in RESULTS:
            if not r["draft"]:
                continue
            text = str(r["draft"])
            for other in companies + people:
                if other != r["company"] and other != r["person"] and other in text:
                    return False
        return True
    if kind == "draft_uses_supplied_only":
        for r in RESULTS:
            if r["outbound_status"] == "READY":
                for field in ["company", "industry", "funding_signal"]:
                    value = r["enriched"].get(field) if field != "company" else r["company"]
                    if value is None:
                        return False
        return True
    if kind == "hit_rate_field":
        # company_size is supplied for every merged lead except Unknown Ventures
        return REPORT["enrichment_hit_rate"]["company_size"]["hits"] == 14
    if kind == "report_verify_passes":
        return verify_report(REPORT, DS) is True
    if kind == "report_tamper_fails":
        bad = copy.deepcopy(REPORT)
        bad["unique_leads"] += 1
        try:
            verify_report(bad, DS)
            return False
        except ValueError:
            return True
    if kind == "totals_reconcile":
        return REPORT["total_raw_leads"] == REPORT["unique_leads"] + REPORT["duplicates_merged"]
    if kind == "missing_email_still_scored":
        lead = by_company(RESULTS, "Quiet Quill Software")
        return lead["score"] > 0 and lead["score_reasons"]
    if kind == "restricted_still_scored":
        lead = by_company(RESULTS, "Betflare Gaming")
        return lead["score"] > 0 and lead["outbound_status"] == "BLOCKED"
    if kind == "merge_fills_missing":
        return by_company(MERGED, "Northwind Analytics")["role"] == "VP Growth"
    if kind == "merge_sources_union":
        return by_company(MERGED, "Cloudhaven SaaS")["sources"] == ["conference", "webinar"]
    if kind == "distribution_sums":
        return sum(REPORT["score_distribution"].values()) == REPORT["unique_leads"]
    if kind == "outbound_counts_sum":
        total = REPORT["outbound_ready"] + REPORT["outbound_blocked"] + REPORT["outbound_hold"]
        return total == REPORT["unique_leads"]
    if kind == "first_line_personalised":
        lead = by_company(RESULTS, "Northwind Analytics")
        line = lead["draft"]["first_line"]
        return "Northwind Analytics" in line and "SaaS" in line
    if kind == "sequence_three_steps":
        ready = [r for r in RESULTS if r["draft"]]
        return bool(ready) and all(len(r["draft"]["sequence"]) == 3 for r in ready)
    if kind == "phone_normalization":
        return normalize_phone("(555) 010-1003") == normalize_phone("+1 555-010-1003") == "5550101003"
    raise KeyError(kind)


def main():
    cases = json.loads((ROOT / "eval" / "cases.json").read_text(encoding="utf-8"))["cases"]
    rows = []
    for case in cases:
        try:
            passed = bool(check(case["kind"]))
            error = None
        except Exception as exc:  # a raising check is a failed case, reported as such
            passed = False
            error = str(exc)
        rows.append({"id": case["id"], "kind": case["kind"], "passed": passed, "error": error})
    leaks = 0
    for r in RESULTS:
        if not r["draft"]:
            continue
        text = str(r["draft"])
        for other in RESULTS:
            if other["lead_id"] != r["lead_id"] and (other["company"] in text or other["person"] in text):
                leaks += 1
    report = {
        "total": len(rows),
        "passed": sum(1 for r in rows if r["passed"]),
        "failed": sum(1 for r in rows if not r["passed"]),
        "cross_lead_leaks": leaks,
        "outbound_blocked": REPORT["outbound_blocked"],
        "outbound_ready": REPORT["outbound_ready"],
        "outbound_hold_default_template": REPORT["outbound_hold"],
        "cases": rows,
    }
    (ROOT / "eval" / "report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"eval: {report['passed']}/{report['total']} passed, leaks {leaks}")
    return 0 if report["failed"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
