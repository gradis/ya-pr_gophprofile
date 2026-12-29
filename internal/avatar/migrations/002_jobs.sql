-- +goose Up
ALTER TABLE avatars
  ALTER COLUMN name TYPE varchar(255),
  ALTER COLUMN mime TYPE varchar(127),
  ADD CONSTRAINT avatar_status CHECK (status IN ('processing','completed','deleting','deleted','failed')),
  ADD COLUMN token text,
  ADD COLUMN working_until timestamptz;
-- Old attempts counted publications, not actual failures.
UPDATE avatars SET attempts=0 WHERE status IN ('processing','deleting');
