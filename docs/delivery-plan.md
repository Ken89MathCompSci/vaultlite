# Delivery plan: MDB phase 1  (fill in as you build)
| Phase | Exit criteria | Key risks | Rollback |
|---|---|---|---|
| 0 Discovery | Signed-off requirements + open-questions log | Unowned decisions | n/a |
| 1 Build | Products + integrations pass client acceptance suite | Contract rule gaps | Feature flag per product |
| 2 Perf & resilience | Meets 120 postings/s ×3 headroom; DR drill within RTO | Hot-account contention | Tune/partition; scale DB |
| 3 Parallel run | 2 weeks zero unexplained reconcile drift | Reconciliation breaks | Mainframe stays system of record |
| 4 Cutover | Cohort migration (5% → 25% → 100%) | Migration data quality | Per-cohort reverse migration plan |
Stakeholders / comms: weekly steering (non-technical: status, risks, decisions needed), daily engineering sync.
