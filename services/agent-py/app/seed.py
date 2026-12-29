"""Seed illustrative AML/KYC rules into regulatory_rules (idempotent).

    python -m app.seed

The rule text below is a paraphrased, simplified sample for demos and tests. It is
NOT legal text or advice; thresholds are illustrative. Embeddings come from the
configured LLM_PROVIDER, so re-run the seed after switching between mock and gemini.
"""

from __future__ import annotations

import asyncio
import uuid

import asyncpg

from app.config import Settings
from app.embedder_factory import build_embedder
from app.embeddings import vector_literal

NAMESPACE = uuid.UUID("6f1d0c0e-7a54-4f55-9d4e-1f6c5f6f0a11")

RULES: list[tuple[str, str, str, str]] = [
    # (corridor, jurisdiction, title, text)
    (
        "SG_ID", "MAS", "MAS Notice PSN01: customer due diligence for cross-border transfers",
        "Payment service providers must identify and verify customers and beneficial owners, and must obtain and "
        "pass on originator and beneficiary information for cross-border wire transfers above SGD 1,500. Enhanced "
        "due diligence applies to higher-risk customers, including payments to jurisdictions with elevated "
        "money-laundering risk.",
    ),
    (
        "SG_ID", "MAS", "Structuring and split-payment monitoring",
        "Several smaller payments that together approach or exceed a reporting threshold, especially when sent "
        "close together to the same or related beneficiaries, are a classic structuring indicator. Where the "
        "purpose is unclear or invoice support is missing, escalate for manual review and consider filing a "
        "suspicious transaction report (STR) with the Suspicious Transaction Reporting Office.",
    ),
    (
        "SG_ID", "MAS", "Offshore consulting and services settlements",
        "Payments for consulting or intermediary services to offshore or newly created entities require "
        "supporting commercial documentation (contract, invoice). Vague descriptions, urgency pressure or "
        "round-sum settlements without documentation raise the risk rating.",
    ),
    (
        "MY_SG", "BNM", "BNM AML/CFT policy: transaction monitoring",
        "Reporting institutions under AMLA 2001 must monitor transactions against the customer profile and "
        "report suspicious transactions to the Financial Intelligence and Enforcement Department. Unexplained "
        "increases in frequency or value compared with the customer's history require review.",
    ),
    (
        "MY_SG", "BNM", "Cross-border remittance purpose and source of funds",
        "Remittances must record the purpose of payment and the relationship between sender and beneficiary. "
        "Large or repeated remittances without a plausible economic purpose, or funded from unclear sources, "
        "require enhanced due diligence before release.",
    ),
    (
        "MY_SG", "MAS", "MAS Notice PSN01: receiving-side screening",
        "Inbound payments must be screened against targeted financial sanctions lists and the beneficiary's "
        "customer profile. Matches or near-matches must be held and escalated; do not release funds pending "
        "review.",
    ),
    (
        "HK_SG", "HKMA", "AMLO Schedule 2: wire transfer information",
        "Authorized institutions must include originator and recipient information with wire transfers of "
        "HK$8,000 or more and keep records. Customer due diligence applies to occasional transactions of "
        "HK$120,000 or more, or lower amounts when transactions appear linked.",
    ),
    (
        "HK_SG", "HKMA", "HKMA guideline: unusual transaction patterns",
        "Complex, unusually large or unusually patterned transactions without an apparent economic or lawful "
        "purpose must be examined and the findings recorded. Suspicion must be reported to the Joint Financial "
        "Intelligence Unit (JFIU) as soon as practicable.",
    ),
    (
        "HK_SG", "MAS", "Virtual asset and high-risk channel payments",
        "Payments linked to virtual-asset service providers, unlicensed exchanges or cash-intensive "
        "intermediaries are higher risk. Apply enhanced scrutiny to remittance notes that reference crypto "
        "purchases or third-party funding.",
    ),
]


async def seed() -> int:
    settings = Settings()
    embedder = build_embedder(settings)
    conn = await asyncpg.connect(settings.database_url)
    try:
        for corridor, jurisdiction, title, text in RULES:
            rule_id = uuid.uuid5(NAMESPACE, f"{corridor}|{jurisdiction}|{title}")
            embedding = await embedder.embed(f"{corridor} {jurisdiction} {title} {text}")
            await conn.execute(
                """
                INSERT INTO regulatory_rules (id, corridor, jurisdiction, rule_title, rule_text, embedding)
                VALUES ($1, $2, $3, $4, $5, $6::text::vector)
                ON CONFLICT (id) DO UPDATE
                SET rule_text = EXCLUDED.rule_text, embedding = EXCLUDED.embedding
                """,
                rule_id, corridor, jurisdiction, title, text, vector_literal(embedding),
            )
    finally:
        await conn.close()
        await embedder.aclose()
    return len(RULES)


def main() -> None:
    count = asyncio.run(seed())
    print(f"Seeded {count} regulatory rules.")


if __name__ == "__main__":
    main()
