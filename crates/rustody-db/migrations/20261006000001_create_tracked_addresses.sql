-- Create tracked_addresses table
CREATE TABLE tracked_addresses (
    address TEXT PRIMARY KEY NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Case-insensitive index for fast address lookup
CREATE INDEX idx_tracked_addresses_lower ON tracked_addresses(LOWER(address));
