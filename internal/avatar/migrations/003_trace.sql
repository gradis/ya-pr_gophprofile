-- +goose Up
ALTER TABLE avatars ADD COLUMN IF NOT EXISTS trace_parent text NOT NULL DEFAULT '';
