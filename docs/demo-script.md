# 10-minute presales demo (rehearse out loud)
1. (1m) Problem + architecture diagram from README.
2. (2m) Create savings + current accounts; post a deposit; show balance.
3. (2m) Show contract enforcement: overdraft rejection (409) and unbalanced batch (422).
4. (2m) `make chaos`: 200 duplicate requests → one applied. Explain why that matters to a bank.
5. (2m) Kill redpanda; keep posting; restart; show backlog drain and `RECONCILE OK`.
6. (1m) Where it breaks (balance O(n)), what you'd do next, what you need from the client.
Q&A prep: exactly-once myths, hot-account contention, backdated postings, multi-currency, regulatory audit.
