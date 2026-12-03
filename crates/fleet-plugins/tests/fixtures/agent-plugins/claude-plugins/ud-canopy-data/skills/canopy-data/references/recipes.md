# Recipes

## Orders per month

```sql
SELECT date_trunc('month', created_at) AS month, count(*)
FROM orders
WHERE status = 'PAID'
GROUP BY 1
ORDER BY 1;
```

## Top books

```sql
SELECT book_id, count(*) FROM orders GROUP BY 1 ORDER BY 2 DESC LIMIT 10;
```
