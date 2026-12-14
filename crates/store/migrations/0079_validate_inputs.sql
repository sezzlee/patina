ALTER TABLE run VALIDATE CONSTRAINT run_input_wait_range;
ALTER TABLE application VALIDATE CONSTRAINT application_input_wait_range;
ALTER TABLE gateway_operation VALIDATE CONSTRAINT gateway_write_binding, VALIDATE CONSTRAINT gateway_input_fk;
