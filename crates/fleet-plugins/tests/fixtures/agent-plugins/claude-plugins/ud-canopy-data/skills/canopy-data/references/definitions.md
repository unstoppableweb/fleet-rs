# Definitions

## Customer

A row in `customers` with `deleted_at IS NULL`. See `traps.md` → "Test accounts".

## Revenue

The sum of `orders.total` where `status = 'PAID'`. See `routing.md` → "How much revenue".
