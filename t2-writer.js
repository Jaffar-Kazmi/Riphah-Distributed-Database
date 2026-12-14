// T2 writer. Runs INSIDE the shard member that the host cuts off from the network, so it plays
// the part of a client on the minority side of a partition. It writes the critical operation
// (one enrollment document) over and over and records which writes the server acknowledged.
//
// Settings come from environment variables (set by scripts/d3.sh):
//   RUN         run id, for example T2_L_w1
//   W           write concern: 1 or majority
//   CAMPUS      M, L or F
//   DURATION    seconds to keep writing (default 80)
//   WTIMEOUT_MS how long a majority write may wait before it gives up (default 3000)
//
// It writes to the test collection d3_t2.enrollments_probe on the shard's own replica set,
// never to the real enrollments collection.

const env = (typeof process !== 'undefined' && process.env) ? process.env : {};
const RUN = env.RUN || 'T2_test';
const WSET = env.W || 'majority';
const CAMPUS = env.CAMPUS || 'L';
const DURATION = Number(env.DURATION || 80);
const WTIMEOUT = Number(env.WTIMEOUT_MS || 3000);
const MARKER = 'T2-' + RUN;

const wc = (WSET === '1') ? { w: 1 } : { w: 'majority', j: true, wtimeout: WTIMEOUT };
const coll = db.getSiblingDB('d3_t2').getCollection('enrollments_probe');

print('WRITER STARTED run=' + RUN + ' w=' + WSET + ' start=' + new Date().toISOString() +
      ' duration=' + DURATION + 's writeConcern=' + JSON.stringify(wc));

const t0 = Date.now();
let seq = 0, acked = 0, errors = 0;
let secAcked = 0, secErrors = 0, nextReport = 1;
const ranges = [];
const errKinds = {};
let lastOk = -1;

while ((Date.now() - t0) < DURATION * 1000) {
  seq++;
  let ok = false;
  try {
    const r = coll.insertOne(
      { semester: MARKER, seq: seq, campus: CAMPUS, sid: 1 + (seq % 5000), cid: 1 + (seq % 400), w: WSET, ts: new Date() },
      { writeConcern: wc });
    ok = (r.acknowledged === true);
  } catch (e) {
    const kind = (e.codeName || e.name || 'Error');
    errKinds[kind] = (errKinds[kind] || 0) + 1;
  }
  if (ok) {
    acked++;
    secAcked++;
    if (lastOk === seq - 1 && ranges.length > 0) {
      ranges[ranges.length - 1][1] = seq;
    } else {
      ranges.push([seq, seq]);
    }
    lastOk = seq;
  } else {
    errors++;
    secErrors++;
  }
  const el = Date.now() - t0;
  if (el >= nextReport * 1000) {
    let role = '?';
    try { role = db.hello().isWritablePrimary ? 'PRIMARY' : 'not primary'; } catch (e) { role = 'unknown'; }
    print('t=' + nextReport + 's  acknowledged ' + secAcked + '  failed ' + secErrors + '  this member is ' + role);
    secAcked = 0;
    secErrors = 0;
    nextReport = Math.floor(el / 1000) + 1;
  }
  sleep(10);   // about 100 attempts a second
}

print('WRITER FINISHED attempts=' + seq + ' acknowledged=' + acked + ' failed=' + errors);
print('error kinds: ' + JSON.stringify(errKinds));
print('RESULT ' + JSON.stringify({ run: RUN, w: WSET, attempts: seq, acked: acked, errors: errors, ranges: ranges, errKinds: errKinds }));
