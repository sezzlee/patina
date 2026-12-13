-- NULL marks existing sessions whose TypeScript writes may have left unreferenced objects.
ALTER TABLE session ADD COLUMN session_file_prefix_pending boolean;
ALTER TABLE session ALTER COLUMN session_file_prefix_pending SET DEFAULT false;
