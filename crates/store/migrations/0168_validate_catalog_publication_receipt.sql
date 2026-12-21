ALTER TABLE catalog_publication_receipt
    VALIDATE CONSTRAINT receipt_publication,
    VALIDATE CONSTRAINT receipt_previous,
    VALIDATE CONSTRAINT receipt_source;
