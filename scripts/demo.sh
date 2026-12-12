#!/usr/bin/env sh
# Walks through the three outcomes against a running `docker compose up`.
set -e
O=http://localhost:3001; I=http://localhost:3002
curl -s -X PUT $O/products/mug -H 'content-type: application/json' -d '{"priceCents":2500}' >/dev/null
curl -s -X PUT $I/stock/mug -H 'content-type: application/json' -d '{"available":3}' >/dev/null

order() {
  curl -s -X POST $O/orders -H 'content-type: application/json' -H "Idempotency-Key: $1" -d "$2"
}
show() { sleep 1; curl -s $O/orders/$1; echo; }

echo "1) Happy path";        id=$(order k1 '{"customerId":"ana","items":[{"sku":"mug","qty":2}]}' | sed 's/.*"id":"\([^"]*\)".*/\1/'); show $id
echo "2) Card declined";     id=$(order k2 '{"customerId":"blocked-bob","items":[{"sku":"mug","qty":1}]}' | sed 's/.*"id":"\([^"]*\)".*/\1/'); show $id
echo "3) Out of stock";      id=$(order k3 '{"customerId":"carla","items":[{"sku":"mug","qty":5}]}' | sed 's/.*"id":"\([^"]*\)".*/\1/'); show $id
echo "Stock left:"; curl -s $I/stock/mug; echo
