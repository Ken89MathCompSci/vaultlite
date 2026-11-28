"""Fire the same client_batch_id from many threads; assert exactly one batch is applied."""
import concurrent.futures as cf
import json
import urllib.request

API = "http://localhost:8000"


def call(method, path, body=None):
    req = urllib.request.Request(API + path, method=method,
                                 data=json.dumps(body).encode() if body else None,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        return {"error": e.code, "body": e.read().decode()}


call("POST", "/accounts", {"id": "C-STORM", "product_id": "current"})
payload = {"client_batch_id": "storm-1", "postings": [
    {"account_id": "INTERNAL_SETTLEMENT", "amount": "100", "direction": "debit"},
    {"account_id": "C-STORM", "amount": "100", "direction": "credit"}]}
with cf.ThreadPoolExecutor(32) as ex:
    results = list(ex.map(lambda _: call("POST", "/postings", payload), range(200)))
applied = [r for r in results if r.get("duplicate") is False]
bal = call("GET", "/accounts/C-STORM/balance")
print(f"applied={len(applied)} duplicates={sum(r.get('duplicate') is True for r in results)} balance={bal['balance']}")
assert len(applied) == 1 and bal["balance"].startswith("100"), "IDEMPOTENCY VIOLATED"
print("PASS")
