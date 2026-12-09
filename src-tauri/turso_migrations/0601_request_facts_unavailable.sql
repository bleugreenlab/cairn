-- lineage: private
-- cairn/8629: a facts version may say the request cannot be accepted now, and
-- why. Such a version keeps the last available document, so the card still
-- shows the act; NULL means the request was acceptable as of the version.
ALTER TABLE request_facts ADD COLUMN unavailable_reason TEXT;
