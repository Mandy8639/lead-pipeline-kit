"""Lead Pipeline Kit: enrichment waterfall, dedup, scoring, gated outbound."""
from .pipeline import load_dataset, run_pipeline, build_report, verify_report

__all__ = ["load_dataset", "run_pipeline", "build_report", "verify_report"]
