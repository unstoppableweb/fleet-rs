ALTER TABLE extension_state ADD COLUMN mark BLOB CHECK (length(mark) = 16);
UPDATE extension_state SET mark = randomblob(16);

CREATE TRIGGER protect_extension_source BEFORE UPDATE OF data ON plugins
WHEN EXISTS (SELECT 1 FROM extension_state WHERE plugin = OLD.name)
 AND CASE WHEN json_valid(OLD.data) AND json_valid(NEW.data)
          THEN OLD.data->'source' IS NOT NEW.data->'source' ELSE 1 END
BEGIN
    SELECT RAISE(ABORT, 'Cannot change the plugin source while saved lists exist.');
END;
