CREATE TABLE IF NOT EXISTS avatars (
 id uuid PRIMARY KEY,
 owner varchar(255) NOT NULL,
 name text NOT NULL,
 mime text NOT NULL,
 bytes bigint NOT NULL,
 width int NOT NULL,
 height int NOT NULL,
 status text NOT NULL DEFAULT 'processing',
 created_at timestamptz NOT NULL DEFAULT now(),
 updated_at timestamptz NOT NULL DEFAULT now(),
 deleted_at timestamptz,
 retry_at timestamptz NOT NULL DEFAULT now(),
 attempts int NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS avatar_owner ON avatars(owner,created_at DESC) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS avatar_tasks ON avatars(retry_at) WHERE status IN ('processing','deleting');
ALTER TABLE avatars ADD COLUMN IF NOT EXISTS trace_parent text NOT NULL DEFAULT '';
