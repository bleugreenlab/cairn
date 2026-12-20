-- lineage: private
ALTER TABLE executor_leases ADD COLUMN reserved_cores INTEGER CHECK (reserved_cores BETWEEN 1 AND 4294967295);
ALTER TABLE executor_leases ADD COLUMN reserved_memory_bytes INTEGER CHECK (reserved_memory_bytes > 0);
ALTER TABLE executor_leases ADD COLUMN capacity_owner_principal TEXT CHECK (
    (capacity_owner_principal IS NOT NULL) =
    (reserved_cores IS NOT NULL OR reserved_memory_bytes IS NOT NULL)
);
ALTER TABLE executor_leases ADD COLUMN capacity_appearance_json TEXT;
