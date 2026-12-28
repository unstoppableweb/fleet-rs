UPDATE plugin_selections
SET data = json_set(
    data,
    '$.generation', coalesce(data->>'generation', 0) + 1,
    '$.selection.extensions', json((
        SELECT json_group_array(json_set(item.value, '$.stale', json('true')) ORDER BY item.key)
        FROM json_each(plugin_selections.data, '$.selection.extensions') AS item
    ))
)
WHERE EXISTS (
    SELECT 1 FROM json_each(plugin_selections.data, '$.selection.extensions') AS item
    WHERE json_type(item.value, '$.stale') IS NOT 'true'
);
