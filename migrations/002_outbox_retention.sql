-- Lets the relay's retention prune find old *published* rows without scanning the whole outbox.
-- (Without it, "oldest published rows" walks the primary key from the start on every prune run.)
CREATE INDEX outbox_published_at_idx ON outbox (published_at) WHERE published_at IS NOT NULL;
