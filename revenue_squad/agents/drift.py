from __future__ import annotations
import duckdb
from ..models import DatasetProfile, DriftDecision
from ..fingerprint import sha256_text

class DriftAnalystAgent:
    """Compares observed source fields with an explicit, versioned contract.

    Mapping is deliberately deterministic: aliases are allow-listed in the contract.
    An LLM must never silently invent or approve a business-semantic mapping.
    """
    name = "drift_analyst"

    def run(self, con: duckdb.DuckDBPyConnection, profile: DatasetProfile, contract: dict) -> DriftDecision:
        rows = con.execute("DESCRIBE raw_trips").fetchall()
        observed = {str(r[0]).lower(): (str(r[0]), str(r[1]).upper()) for r in rows}
        schema_fingerprint = sha256_text("\n".join(f"{r[0]}:{r[1]}" for r in rows))
        mapping: dict[str, str] = {}
        reasons: list[str] = []
        ambiguous = False
        breaking = False
        for canonical, spec in contract["required_fields"].items():
            candidates = [observed[a.lower()] for a in spec.get("aliases", []) if a.lower() in observed]
            # De-duplicate aliases that differ only in case.
            candidates = list({c[0].lower(): c for c in candidates}.values())
            if not candidates:
                breaking = True
                reasons.append(f"Required field '{canonical}' not found. Allowed aliases: {spec.get('aliases', [])}")
                continue
            if len(candidates) > 1:
                ambiguous = True
                reasons.append(f"Multiple possible source columns for '{canonical}': {[c[0] for c in candidates]}")
                continue
            source_name, source_type = candidates[0]
            accepted = [str(t).upper() for t in spec.get("accepted_types", [])]
            if not any(source_type.startswith(t) for t in accepted):
                breaking = True
                reasons.append(f"Field '{source_name}' has unsupported type {source_type} for '{canonical}'")
                continue
            mapping[canonical] = source_name
        if profile.row_count == 0:
            breaking = True
            reasons.append("Dataset is empty")
        known = {alias.lower() for spec in contract["required_fields"].values() for alias in spec.get("aliases", [])}
        known.update(str(name).lower() for name in contract.get("known_optional_fields", []))
        additive = [name for name, _type in observed.values() if name.lower() not in known]
        if additive:
            reasons.append(f"Non-breaking additive schema drift detected; unrecognized columns are not used: {additive}")
        status = "BREAKING" if breaking else "AMBIGUOUS" if ambiguous else "COMPATIBLE"
        if status == "COMPATIBLE":
            reasons.append("All required fields resolved through allow-listed aliases and accepted physical types")
        return DriftDecision(status=status, mapping=mapping, reasons=reasons, schema_fingerprint=schema_fingerprint)
