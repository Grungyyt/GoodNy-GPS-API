CREATE TABLE IF NOT EXISTS reports (
  id TEXT PRIMARY KEY,
  type TEXT NOT NULL,
  lat DOUBLE PRECISION NOT NULL,
  lng DOUBLE PRECISION NOT NULL,
  area TEXT NOT NULL DEFAULT 'Près de vous',
  confirmations INTEGER NOT NULL DEFAULT 1 CHECK (confirmations >= 1),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL DEFAULT now() + interval '24 hours'
);

CREATE INDEX IF NOT EXISTS reports_expires_at_idx ON reports (expires_at);
CREATE INDEX IF NOT EXISTS reports_created_at_idx ON reports (created_at DESC, id DESC);
