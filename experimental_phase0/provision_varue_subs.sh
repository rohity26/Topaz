#!/usr/bin/env bash
# FALLBACK ONLY -- the normal path does not use this.
#
# docker-compose-cu-varue.yaml seeds all 18 subscribers from
# subscriber_db_varue.csv on every container start, which is what makes them
# survive the 42 stack restarts. Use this script only to repair a running core
# that somehow came up without them.
#
# Add the 8 extra open5gs subscribers that Exp 3 (varying UEs per DU) needs.
#
# Each new subscriber is CLONED from the existing 001010123456780 document, so
# it inherits whatever slice/session/qos shape this open5gs build expects; only
# imsi, security.k and the static UE IPv4 are changed. OPc is deliberately left
# at the shared 63BFA50E... value because every UE config uses that one and
# authentication only requires the two sides to agree.
#
# Idempotent: an IMSI that is already present is skipped, so this is safe to run
# before every topology.
set -u
BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SUBS_JSON="${BASE_DIR}/varue_new_subscribers.json"
TEMPLATE_IMSI="001010123456780"

[ -f "$SUBS_JSON" ] || { echo "missing $SUBS_JSON"; exit 1; }

# wait for the core's mongo to answer
for i in $(seq 1 30); do
  docker exec open5gs_5gc mongosh --quiet open5gs --eval 'db.runCommand({ping:1}).ok' 2>/dev/null | grep -q 1 && break
  [ "$i" = 30 ] && { echo "mongo in open5gs_5gc never came up"; exit 1; }
  sleep 2
done

NEW_JSON="$(cat "$SUBS_JSON")"
docker exec -i open5gs_5gc mongosh --quiet open5gs --eval "
const NEW = $NEW_JSON;
const tmpl = db.subscribers.findOne({imsi: '$TEMPLATE_IMSI'});
if (!tmpl) { print('ERROR: template subscriber $TEMPLATE_IMSI not found'); quit(1); }
let added = 0, skipped = 0;
for (const s of NEW) {
  if (db.subscribers.countDocuments({imsi: s.imsi}) > 0) { skipped++; continue; }
  const d = JSON.parse(JSON.stringify(tmpl));
  delete d._id;
  d.imsi = s.imsi;
  d.security.k = s.k;
  d.slice[0].session[0].ue = { ipv4: s.ip };
  db.subscribers.insertOne(d);
  added++;
}
print('added ' + added + ', already present ' + skipped +
      ', total subscribers now ' + db.subscribers.countDocuments({}));
"
