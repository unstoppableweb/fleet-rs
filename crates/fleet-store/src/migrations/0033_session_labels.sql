UPDATE sessions
SET data = json_set(data, '$.labels', json('{}'))
WHERE json_type(data, '$.labels') IS NULL;
