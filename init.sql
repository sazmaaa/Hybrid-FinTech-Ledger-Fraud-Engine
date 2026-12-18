CREATE TABLE payments_clean (
  transaction_id TEXT, card_id TEXT, merchant_id TEXT,
  amount DOUBLE PRECISION, event_time TIMESTAMP
);

CREATE TABLE quarantine_payments (
  raw_payload TEXT, failure_reason TEXT, received_at TIMESTAMP DEFAULT now()
);

CREATE TABLE fraud_alerts (
  card_id TEXT, window_start TIMESTAMP, window_end TIMESTAMP,
  txn_count INT, total_amount DOUBLE PRECISION,
  PRIMARY KEY (card_id, window_start)
);
