"""Core pipeline: ingest, enrichment waterfall, dedup, scoring, outbound, reporting.

Stdlib only. One shared frozen dataset feeds every step, so every number in
the report reconciles by construction and can be recomputed by verify_report.
"""
import copy
import json
import re
from pathlib import Path

DATASET_PATH = Path(__file__).with_name("dataset.json")
ENRICH_FIELDS = ["company_size", "industry", "tech_stack", "funding_signal"]
RESTRICTED_DEFAULT = ["Gambling", "Tobacco", "Payday Lending"]


def load_dataset(path=None):
    p = Path(path) if path else DATASET_PATH
    return json.loads(p.read_text(encoding="utf-8"))


def normalize_phone(phone):
    digits = re.sub(r"\D", "", phone or "")
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return digits


def normalize_email(email):
    return (email or "").strip().lower()


# ---------- Dedup and merge ----------

def dedup_merge(leads):
    """Merge leads that share a normalized email or a normalized phone.

    Idempotent: merging an already merged list returns the same list.
    The canonical record is the earliest lead_id in each group. Missing
    fields on the canonical record are filled from later duplicates, and
    the source list is the sorted union of group sources.
    """
    parent = list(range(len(leads)))

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)

    by_email = {}
    by_phone = {}
    for i, lead in enumerate(leads):
        email = normalize_email(lead.get("email"))
        phone = normalize_phone(lead.get("phone"))
        if email:
            if email in by_email:
                union(i, by_email[email])
            else:
                by_email[email] = i
        if phone:
            if phone in by_phone:
                union(i, by_phone[phone])
            else:
                by_phone[phone] = i

    groups = {}
    for i in range(len(leads)):
        groups.setdefault(find(i), []).append(i)

    merged = []
    for root in sorted(groups, key=lambda r: min(leads[i]["lead_id"] for i in groups[r])):
        idxs = sorted(groups[root], key=lambda i: leads[i]["lead_id"])
        base = copy.deepcopy(leads[idxs[0]])
        sources = []
        member_ids = []
        for i in idxs:
            for mid in leads[i].get("member_ids", []) or [leads[i]["lead_id"]]:
                if mid not in member_ids:
                    member_ids.append(mid)
            src = leads[i].get("source")
            if src and src not in sources:
                sources.append(src)
            # A merged record may already carry a sources list; keep it.
            for s in leads[i].get("sources", []) or []:
                if s not in sources:
                    sources.append(s)
            for field in ["company", "person", "role", "email", "phone", "domain"]:
                if not base.get(field) and leads[i].get(field):
                    base[field] = leads[i][field]
        base["sources"] = sorted(sources)
        base["member_ids"] = sorted(member_ids)
        base.pop("source", None)
        merged.append(base)
    merged.sort(key=lambda r: r["lead_id"])
    return merged


# ---------- Enrichment waterfall ----------

def enrich_lead(lead, dataset):
    """Enrich one lead from the frozen lookup tables.

    Returns a new dict with an `enriched` dict and a `provenance` dict.
    Provenance maps each field to the source that supplied it, or to
    the string "miss" when no table supplied it.
    """
    out = copy.deepcopy(lead)
    domain = (lead.get("domain") or "").strip().lower()
    enriched = {}
    provenance = {}
    tables = dataset.get("enrichment_tables", {})
    for field in ENRICH_FIELDS:
        table = tables.get(field, {})
        if domain in table:
            value, source = table[domain]
            enriched[field] = copy.deepcopy(value)
            provenance[field] = source
        else:
            enriched[field] = None
            provenance[field] = "miss"
    out["enriched"] = enriched
    out["provenance"] = provenance
    return out


# ---------- Scoring ----------

def score_lead(lead, dataset):
    """Score an enriched lead. Every point awarded carries a written reason."""
    enriched = lead.get("enriched", {})
    score = 0
    reasons = []
    size = enriched.get("company_size")
    if size is not None:
        if 11 <= size <= 50:
            score += 20
            reasons.append(f"company size {size} in the 11 to 50 sweet spot: +20")
        elif 51 <= size <= 200:
            score += 15
            reasons.append(f"company size {size} in the 51 to 200 band: +15")
        elif size > 200:
            score += 10
            reasons.append(f"company size {size} above 200: +10")
        else:
            reasons.append(f"company size {size} below 11: +0")
    else:
        reasons.append("company size unknown: +0")
    industry = enriched.get("industry")
    if industry in dataset.get("target_industries", []):
        score += 25
        reasons.append(f"industry {industry} is a target industry: +25")
    elif industry:
        reasons.append(f"industry {industry} is not a target industry: +0")
    else:
        reasons.append("industry unknown: +0")
    role = (lead.get("role") or "").strip()
    senior_words = ["vp", "vice president", "head", "director", "founder", "chief"]
    if any(w in role.lower() for w in senior_words):
        score += 25
        reasons.append(f"role {role} is a senior decision maker role: +25")
    elif "manager" in role.lower() or "lead" in role.lower():
        score += 15
        reasons.append(f"role {role} is a manager or lead role: +15")
    elif role:
        score += 5
        reasons.append(f"role {role} is an individual contributor role: +5")
    else:
        reasons.append("role missing: +0")
    funding = enriched.get("funding_signal")
    if funding in ("Series A", "Series B", "Series C"):
        score += 20
        reasons.append(f"funding signal {funding}: +20")
    elif funding == "Seed":
        score += 10
        reasons.append("funding signal Seed: +10")
    elif funding:
        reasons.append(f"funding signal {funding}: +0")
    else:
        reasons.append("funding signal unknown: +0")
    tech = enriched.get("tech_stack") or []
    hits = [t for t in tech if t in dataset.get("target_tech", [])]
    if hits:
        score += 10
        reasons.append(f"tech stack includes {', '.join(hits)}: +10")
    else:
        reasons.append("no target tech in stack: +0")
    out = copy.deepcopy(lead)
    out["score"] = score
    out["score_reasons"] = reasons
    return out


# ---------- Outbound gate and drafts ----------

DEFAULT_TEMPLATE_FIELDS = ["company", "industry", "funding_signal"]


def _field_value(lead, field):
    if field in ("company", "person", "role"):
        return lead.get(field)
    return (lead.get("enriched") or {}).get(field)


def generate_draft(lead, dataset, template_fields=None):
    """Return a draft dict with status READY, HOLD, or BLOCKED.

    BLOCKED: restricted industry, competitor domain, or missing email.
    HOLD: the template asks for a field enrichment did not supply.
    READY: a personalised draft built only from supplied fields.
    Nothing is ever sent. Drafts only.
    """
    fields = list(template_fields) if template_fields is not None else list(DEFAULT_TEMPLATE_FIELDS)
    enriched = lead.get("enriched") or {}
    industry = enriched.get("industry")
    restricted = dataset.get("restricted_industries", RESTRICTED_DEFAULT)
    if industry in restricted:
        return {"status": "BLOCKED", "reason": f"restricted industry: {industry}", "draft": None}
    if (lead.get("domain") or "") in dataset.get("competitor_domains", []):
        return {"status": "BLOCKED", "reason": "competitor domain", "draft": None}
    if not normalize_email(lead.get("email")):
        return {"status": "BLOCKED", "reason": "missing email", "draft": None}
    for field in fields:
        value = _field_value(lead, field)
        if value is None or value == "" or value == []:
            return {"status": "HOLD", "reason": f"unsupplied field: {field}", "draft": None}
    first_name = (lead.get("person") or "").split(" ")[0]
    company = lead.get("company")
    tech = enriched.get("tech_stack") or []
    tech_note = f" on {tech[0]}" if tech else ""
    first_line = (
        f"Hi {first_name}, saw {company} is growing in {industry} "
        f"after its {enriched.get('funding_signal')} round."
    )
    body = (
        f"{first_line} Teams like yours{tech_note} usually hit a wall turning "
        f"interest into booked meetings. We built a pipeline that enriches every "
        f"lead and drafts the first touch, with a person approving every send. "
        f"Worth a short look at how it would run on the {company} list?"
    )
    sequence = [
        {"step": 1, "subject": f"{company} pipeline idea", "body": body},
        {"step": 2, "subject": "Bump: enrichment before outreach",
         "body": f"Hi {first_name}, quick bump. The idea is enrichment first, draft second, approval always. Happy to share the {company} example."},
        {"step": 3, "subject": "Closing the loop",
         "body": f"Hi {first_name}, last note from me. If pipeline is not a priority this quarter, no hard feelings. The {company} draft stays ready if timing changes."},
    ]
    return {"status": "READY", "reason": "gate passed", "draft": {"first_line": first_line, "sequence": sequence}}


# ---------- Full pipeline and reporting ----------

def run_pipeline(dataset=None):
    ds = dataset if dataset is not None else load_dataset()
    merged = dedup_merge(ds["raw_leads"])
    enriched = [enrich_lead(lead, ds) for lead in merged]
    scored = [score_lead(lead, ds) for lead in enriched]
    results = []
    for lead in scored:
        outcome = generate_draft(lead, ds)
        item = copy.deepcopy(lead)
        item["outbound_status"] = outcome["status"]
        item["outbound_reason"] = outcome["reason"]
        item["draft"] = outcome["draft"]
        results.append(item)
    results.sort(key=lambda r: (-r["score"], r["lead_id"]))
    return results


def build_report(dataset=None):
    ds = dataset if dataset is not None else load_dataset()
    results = run_pipeline(ds)
    raw_count = len(ds["raw_leads"])
    unique_count = len(results)
    hit_rate = {}
    for field in ENRICH_FIELDS:
        hits = sum(1 for r in results if r["provenance"].get(field) != "miss")
        hit_rate[field] = {"hits": hits, "total": unique_count,
                           "rate": round(hits / unique_count, 4) if unique_count else 0.0}
    distribution = {"0_to_39": 0, "40_to_69": 0, "70_to_100": 0}
    for r in results:
        if r["score"] >= 70:
            distribution["70_to_100"] += 1
        elif r["score"] >= 40:
            distribution["40_to_69"] += 1
        else:
            distribution["0_to_39"] += 1
    return {
        "total_raw_leads": raw_count,
        "unique_leads": unique_count,
        "duplicates_merged": raw_count - unique_count,
        "enrichment_hit_rate": hit_rate,
        "score_distribution": distribution,
        "outbound_ready": sum(1 for r in results if r["outbound_status"] == "READY"),
        "outbound_blocked": sum(1 for r in results if r["outbound_status"] == "BLOCKED"),
        "outbound_hold": sum(1 for r in results if r["outbound_status"] == "HOLD"),
        "leads": results,
    }


def verify_report(report, dataset=None):
    """Recompute everything from the dataset and fail on any mismatch."""
    expected = build_report(dataset)
    keys = ["total_raw_leads", "unique_leads", "duplicates_merged",
            "enrichment_hit_rate", "score_distribution",
            "outbound_ready", "outbound_blocked", "outbound_hold"]
    for key in keys:
        if report.get(key) != expected[key]:
            raise ValueError(f"report mismatch on {key}: {report.get(key)} != {expected[key]}")
    if len(report.get("leads", [])) != expected["unique_leads"]:
        raise ValueError("report leads length mismatch")
    for got, want in zip(sorted(report["leads"], key=lambda r: r["lead_id"]),
                         sorted(expected["leads"], key=lambda r: r["lead_id"])):
        for field in ["lead_id", "score", "outbound_status", "provenance"]:
            if got.get(field) != want.get(field):
                raise ValueError(f"lead {want['lead_id']} mismatch on {field}")
    return True
