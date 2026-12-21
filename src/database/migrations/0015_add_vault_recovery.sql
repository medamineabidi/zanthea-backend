ALTER TABLE vault ADD COLUMN recovery_salt TEXT NOT NULL DEFAULT '';
ALTER TABLE vault ADD COLUMN recovery_verification_token TEXT NOT NULL DEFAULT '';
