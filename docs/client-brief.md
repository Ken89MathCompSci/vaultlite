# Fictional client: Merlion Digital Bank (MDB)

**Context:** MDB, a Singapore digital retail bank, is replacing a mainframe deposits system.
**Scope (phase 1):** savings + current accounts, 150k customers, ~120 postings/s peak, nightly interest/fees.
**Constraints:** MAS TRM-aligned controls; RPO ≤ 1 min, RTO ≤ 15 min; no downtime window for cutover;
existing GL expects a daily file; fraud engine consumes real-time transactions; client team is Java-heavy, 2 SREs.
**Ambiguities to resolve in discovery** (practise asking these):
- Who owns rounding policy and day-count convention (365 vs actual)?
- Is overdraft interest in scope? Backdated postings allowed?
- Real-time vs batch GL feed? Which side is system of record during parallel run?
- Data residency and key management requirements?
