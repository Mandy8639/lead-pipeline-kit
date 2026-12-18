import copy
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lead_pipeline import build_report, load_dataset, run_pipeline, verify_report
from lead_pipeline.pipeline import dedup_merge, enrich_lead, generate_draft, normalize_phone, score_lead

DS = load_dataset()


def merged():
    return dedup_merge(DS["raw_leads"])


def by_company(leads, name):
    return [x for x in leads if x["company"] == name][0]


def test_totals_reconcile():
    r = build_report(DS)
    assert r["total_raw_leads"] == 18
    assert r["unique_leads"] == 15
    assert r["duplicates_merged"] == 3
    assert r["total_raw_leads"] == r["unique_leads"] + r["duplicates_merged"]


def test_duplicate_by_email_merged():
    m = merged()
    north = by_company(m, "Northwind Analytics")
    assert north["member_ids"] == ["L001", "L002"]


def test_duplicate_by_phone_merged_despite_formatting():
    assert normalize_phone("(555) 010-1003") == normalize_phone("+1 555-010-1003")
    m = merged()
    helios = by_company(m, "Helios Billing")
    assert helios["member_ids"] == ["L003", "L004"]
    # Merge filled the email that the phone duplicate was missing on L004 side
    # and kept the canonical email from L003.
    assert helios["email"] == "marcus@heliosbilling.example"


def test_exact_duplicate_merged():
    m = merged()
    cloud = by_company(m, "Cloudhaven SaaS")
    assert cloud["member_ids"] == ["L015", "L016"]
    assert sorted(cloud["sources"]) == ["conference", "webinar"]


def test_merge_fills_missing_role():
    m = merged()
    north = by_company(m, "Northwind Analytics")
    assert north["role"] == "VP Growth"


def test_idempotent_remerge():
    once = merged()
    twice = dedup_merge(copy.deepcopy(once))
    assert twice == once


def test_enrichment_provenance_hit_and_miss():
    m = merged()
    north = enrich_lead(by_company(m, "Northwind Analytics"), DS)
    assert north["provenance"]["company_size"] == "company_db"
    assert north["enriched"]["company_size"] == 120
    unknown = enrich_lead(by_company(m, "Unknown Ventures"), DS)
    assert unknown["provenance"]["industry"] == "miss"
    assert unknown["enriched"]["industry"] is None


def test_enrichment_fallback_source_recorded():
    m = merged()
    cart = enrich_lead(by_company(m, "Cartlane Commerce"), DS)
    assert cart["provenance"]["industry"] == "industry_fallback"
    pay = enrich_lead(by_company(m, "Paynest Finance"), DS)
    assert pay["provenance"]["tech_stack"] == "tech_fallback"


def test_scoring_reasons_present_for_all():
    for lead in run_pipeline(DS):
        assert lead["score_reasons"]
        assert all(isinstance(x, str) and x for x in lead["score_reasons"])


def test_scoring_known_lead():
    m = merged()
    north = score_lead(enrich_lead(by_company(m, "Northwind Analytics"), DS), DS)
    # size 120: +15, SaaS: +25, VP Growth: +25, Series B: +20, HubSpot: +10
    assert north["score"] == 95


def test_outbound_ready_for_top_lead():
    results = run_pipeline(DS)
    north = by_company(results, "Northwind Analytics")
    assert north["outbound_status"] == "READY"
    assert "Northwind Analytics" in north["draft"]["first_line"]
    assert len(north["draft"]["sequence"]) == 3


def test_block_restricted_industry():
    results = run_pipeline(DS)
    bet = by_company(results, "Betflare Gaming")
    assert bet["outbound_status"] == "BLOCKED"
    assert "restricted" in bet["outbound_reason"]


def test_block_competitor_domain():
    results = run_pipeline(DS)
    rival = by_company(results, "RivalReach")
    assert rival["outbound_status"] == "BLOCKED"
    assert "competitor" in rival["outbound_reason"]


def test_block_missing_email():
    results = run_pipeline(DS)
    quiet = by_company(results, "Quiet Quill Software")
    assert quiet["outbound_status"] == "BLOCKED"
    assert "missing email" in quiet["outbound_reason"]


def test_hold_on_unsupplied_field():
    m = merged()
    unknown = enrich_lead(by_company(m, "Unknown Ventures"), DS)
    unknown["email"] = "alex@unknownventures.example"
    outcome = generate_draft(unknown, DS, template_fields=["funding_signal"])
    assert outcome["status"] == "HOLD"
    assert "funding_signal" in outcome["reason"]


def test_no_cross_lead_leak():
    results = run_pipeline(DS)
    companies = [r["company"] for r in results]
    people = [r["person"] for r in results]
    for r in results:
        if not r["draft"]:
            continue
        text = json_text = str(r["draft"])
        for other in companies:
            if other != r["company"]:
                assert other not in text
        for other in people:
            if other != r["person"]:
                assert other not in text


def test_report_counts_match_leads():
    r = build_report(DS)
    dist = r["score_distribution"]
    assert sum(dist.values()) == r["unique_leads"]
    assert r["outbound_ready"] + r["outbound_blocked"] + r["outbound_hold"] == r["unique_leads"]
    for field, v in r["enrichment_hit_rate"].items():
        assert 0 <= v["rate"] <= 1
        assert v["total"] == r["unique_leads"]


def test_verify_report_passes_and_tamper_fails():
    r = build_report(DS)
    assert verify_report(r, DS) is True
    bad = copy.deepcopy(r)
    bad["outbound_ready"] += 1
    try:
        verify_report(bad, DS)
        raised = False
    except ValueError:
        raised = True
    assert raised
