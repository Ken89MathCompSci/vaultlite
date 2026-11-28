-- Balance convention: balance = credits - debits (customer deposits are liabilities).
CREATE TABLE accounts (
  id          text PRIMARY KEY,
  product_id  text NOT NULL,
  status      text NOT NULL DEFAULT 'open' CHECK (status IN ('open','closed')),
  created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE posting_batches (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  client_batch_id text NOT NULL UNIQUE,          -- idempotency key (backstop; account locks serialize first)
  metadata        jsonb NOT NULL DEFAULT '{}',
  created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE postings (                            -- append-only: no UPDATE/DELETE in code paths
  id          bigserial PRIMARY KEY,
  batch_id    uuid NOT NULL REFERENCES posting_batches(id),
  account_id  text NOT NULL REFERENCES accounts(id),
  amount      numeric(20,4) NOT NULL CHECK (amount > 0),
  direction   text NOT NULL CHECK (direction IN ('credit','debit')),
  asset       text NOT NULL DEFAULT 'SGD'
);
CREATE INDEX postings_account_idx ON postings (account_id, asset);

CREATE TABLE outbox (                              -- transactional outbox -> Kafka (at-least-once)
  id           bigserial PRIMARY KEY,
  topic        text NOT NULL,
  key          text NOT NULL,
  payload      jsonb NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

INSERT INTO accounts (id, product_id) VALUES
  ('INTERNAL_INTEREST_EXPENSE','internal'),
  ('INTERNAL_FEE_INCOME','internal'),
  ('INTERNAL_SETTLEMENT','internal');
