#!/usr/bin/env bash
# End-to-end demo of a running slotd stack (`make demo` starts it in Docker).
#
# Walks through the product and checks each claim on the way; exits non-zero
# if any check fails, so CI runs it as a smoke test of the real image:
#   1. a provider with weekly availability in Europe/Berlin
#   2. free slots computed from it
#   3. N clients race for one slot: exactly one wins, the rest get 409
#   4. replaying the winner's request with its Idempotency-Key returns the
#      stored response instead of booking twice
#   5. confirm
#   6. the worker emails the customer for each event (outbox -> NATS)
#   7. the expiry and reminder jobs were scheduled in the same transactions
#   8. one Jaeger trace covers the request, its SQL, and the email it caused
#
# Needs bash, curl and docker compose (for logs and SQL); no jq.
set -euo pipefail
cd "$(dirname "$0")/.."

API=${API_URL:-http://localhost:8080}
JAEGER=${JAEGER_URL:-http://localhost:16686}
GRAFANA=${GRAFANA_URL:-http://localhost:3000}
RACERS=${RACERS:-50}
SLOT=2030-01-07T09:00:00Z # Monday 10:00 Berlin

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

bold=$'\033[1m' green=$'\033[32m' red=$'\033[31m' dim=$'\033[2m' reset=$'\033[0m'
step() { printf '\n%s== %s%s\n' "$bold" "$*" "$reset"; }
ok() { printf '   %s✓%s %s\n' "$green" "$reset" "$*"; }
note() { printf '   %s%s%s\n' "$dim" "$*" "$reset"; }
fail() {
	printf '   %s✗ %s%s\n' "$red" "$*" "$reset"
	exit 1
}
# field NAME: first "NAME":"value" in the JSON on stdin.
field() { sed -n "s/.*\"$1\":\"\([^\"]*\)\".*/\1/p" | head -n1; }
uuid() {
	if command -v uuidgen >/dev/null 2>&1; then
		uuidgen | tr '[:upper:]' '[:lower:]'
	else
		cat /proc/sys/kernel/random/uuid
	fi
}
json() { curl -fsS -H 'Content-Type: application/json' "$@"; }

step "Waiting for the API at $API"
for i in $(seq 1 90); do
	curl -fsS "$API/readyz" >/dev/null 2>&1 && break
	[ "$i" = 90 ] && fail "API not ready after 90s (docker compose --profile app logs api)"
	sleep 1
done
ok "ready"

step "1. Create a provider in Europe/Berlin, open Mondays 09:00-12:00 local time"
provider=$(json -X POST "$API/v1/providers" -d '{"name":"Dr. Demo","timezone":"Europe/Berlin"}' | field id)
[ -n "$provider" ] || fail "no provider id"
json -o /dev/null -X PUT "$API/v1/providers/$provider/availability" \
	-d '{"rules":[{"weekday":"monday","start":"09:00","end":"12:00"}]}'
ok "provider $provider"

step "2. List free one-hour slots on Monday 2030-01-07"
slots=$(curl -fsS -G "$API/v1/providers/$provider/slots" \
	--data-urlencode from=2030-01-07T00:00:00Z --data-urlencode to=2030-01-08T00:00:00Z -d duration=60)
n=$(printf '%s' "$slots" | grep -o '"start"' | wc -l | tr -d ' ')
[ "$n" = 3 ] || fail "expected 3 slots, got $n: $slots"
ok "3 slots: 09:00, 10:00, 11:00 Berlin = 08:00Z, 09:00Z, 10:00Z (rules are wall-clock time)"

step "3. $RACERS clients try to hold the 10:00 slot at the same moment"
for i in $(seq 1 "$RACERS"); do
	uuid >"$tmp/key.$i"
	printf '{"provider_id":"%s","customer_id":"%s","start":"%s","duration":60}' "$provider" "$(uuid)" "$SLOT" >"$tmp/req.$i"
done
for i in $(seq 1 "$RACERS"); do
	curl -sS -o "$tmp/body.$i" -w '%{http_code}' -X POST "$API/v1/bookings" \
		-H 'Content-Type: application/json' -H "Idempotency-Key: $(cat "$tmp/key.$i")" \
		-d @"$tmp/req.$i" >"$tmp/code.$i" &
done
wait
won=$(grep -lx 201 "$tmp"/code.* | wc -l | tr -d ' ')
taken=$(grep -lx 409 "$tmp"/code.* | wc -l | tr -d ' ')
[ "$won" = 1 ] && [ "$taken" = $((RACERS - 1)) ] || fail "won=$won slot_taken=$taken (other: $(cat "$tmp"/code.* | sort | uniq -c | tr '\n' ' '))"
winner=$(grep -lx 201 "$tmp"/code.* | sed 's/.*code\.//')
booking=$(field id <"$tmp/body.$winner")
ok "exactly 1 hold won (booking $booking); $taken got 409 slot_taken"
note "the database's exclusion constraint decides; there is no check-then-insert to race"

step "4. The winner's client retries the same request with the same Idempotency-Key"
code=$(curl -sS -D "$tmp/replay.h" -o "$tmp/replay.b" -w '%{http_code}' -X POST "$API/v1/bookings" \
	-H 'Content-Type: application/json' -H "Idempotency-Key: $(cat "$tmp/key.$winner")" -d @"$tmp/req.$winner")
replayed=$(grep -i '^idempotent-replayed:' "$tmp/replay.h" | tr -d '\r' | awk '{print $2}')
[ "$code" = 201 ] && [ "$replayed" = true ] && [ "$(field id <"$tmp/replay.b")" = "$booking" ] ||
	fail "replay: HTTP $code, Idempotent-Replayed=$replayed"
ok "same response replayed (Idempotent-Replayed: true): no second booking, no second 409"

step "5. Confirm the hold"
status=$(json -X POST "$API/v1/bookings/$booking/confirm" -H "Idempotency-Key: $(uuid)" | field status)
[ "$status" = confirmed ] || fail "status=$status"
ok "confirmed"

step "6. The worker relays both events through NATS and emails the customer"
emails=0
for _ in $(seq 1 30); do
	emails=$(docker compose --profile app logs --no-log-prefix worker 2>/dev/null |
		grep '"notification sent' | grep -c "$booking" || true)
	[ "$emails" -ge 2 ] && break
	sleep 0.5
done
[ "$emails" -ge 2 ] || fail "expected 2 emails for $booking in the worker log, found $emails"
docker compose --profile app logs --no-log-prefix worker | grep '"notification sent' | grep "$booking" |
	sed -n 's/.*"subject":"\([^"]*\)".*/\1/p' | sed 's/^/   ✉  /'
ok "held + confirmed emails sent (mock: logged by the worker)"

step "7. Jobs scheduled in the same transactions as the hold and the confirmation"
docker compose exec -T postgres psql -U slotd -At -F ' | ' -c \
	"SELECT kind, status, to_char(run_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI\"Z\"') FROM jobs
	 WHERE payload->>'booking_id' = '$booking' ORDER BY run_at" >"$tmp/jobs"
sed 's/^/   /' "$tmp/jobs"
grep -q '^expire_hold' "$tmp/jobs" && grep -q '^send_reminder.*2030-01-06 09:00Z' "$tmp/jobs" ||
	fail "expected expire_hold and send_reminder (24h before start)"
ok "expire_hold at the hold's expiry (a no-op now: it is confirmed); reminder 24h before the start"

step "8. One trace from the HTTP request to the email it caused"
# The api's access log line for the confirm carries its trace_id.
trace=$(docker compose --profile app logs --no-log-prefix api 2>/dev/null |
	grep '"route":"POST /v1/bookings/{id}/confirm"' | grep "$booking" | tail -n1 |
	sed -n 's/.*"trace_id":"\([0-9a-f]*\)".*/\1/p' || true)
[ -n "$trace" ] || trace=$(docker compose --profile app logs --no-log-prefix api 2>/dev/null |
	grep '"route":"POST /v1/bookings/{id}/confirm"' | tail -n1 | sed -n 's/.*"trace_id":"\([0-9a-f]*\)".*/\1/p' || true)
if [ -n "$trace" ] && curl -fsS "$JAEGER/" >/dev/null 2>&1; then
	found=""
	for _ in $(seq 1 30); do # spans are exported in batches every few seconds
		if curl -fsS "$JAEGER/api/traces/$trace" -o "$tmp/trace.json" 2>/dev/null &&
			grep -q '"operationName":"send email"' "$tmp/trace.json"; then
			found=1
			break
		fi
		sleep 1
	done
	[ -n "$found" ] || fail "trace $trace has no email span"
	spans=$(grep -o '"operationName"' "$tmp/trace.json" | wc -l | tr -d ' ')
	ok "$spans spans across slotd-api and slotd-worker: request → SQL → publish → process → send email"
	note "$JAEGER/trace/$trace"
else
	trace=""
	note "Jaeger not reachable at $JAEGER (or tracing off); skipped. make up starts it."
fi

step "Done. Explore:"
note "Jaeger    $JAEGER${trace:+/trace/$trace}"
note "Grafana   $GRAFANA/d/slotd-overview  (dashboard: slotd overview)"
note "API       $API  (contract: api/openapi.yaml)"
note "Stop:     make down"
