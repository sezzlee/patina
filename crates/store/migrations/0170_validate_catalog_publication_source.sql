ALTER TABLE catalog_publication_source
    VALIDATE CONSTRAINT publication_source_receipt,
    VALIDATE CONSTRAINT publication_source_revision_fk;
