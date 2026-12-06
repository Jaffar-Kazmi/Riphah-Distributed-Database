// Runs against mongos. Registers the three campus shards, defines one zone per campus
// and shards the collections so that every campus owns its own data (zone sharding).
//
//   students, enrollments : shard key { campus, sid }   (enrollments carry the student's campus,
//                                                        i.e. derived fragmentation by SID)
//   courses               : shard key { campus, cid }
//   faculty_public        : shard key { site, fid }     (three full copies, one per campus zone)
//   faculty_payroll       : not sharded, lives on the database primary shard = Main
const DB = 'riphah';

const shards = [
  { id: 'shardMain',       zone: 'MAIN',       campus: 'M', hosts: 'm1:27018,m2:27018,m3:27018' },
  { id: 'shardLahore',     zone: 'LAHORE',     campus: 'L', hosts: 'l1:27018,l2:27018,l3:27018' },
  { id: 'shardFaisalabad', zone: 'FAISALABAD', campus: 'F', hosts: 'f1:27018,f2:27018,f3:27018' }
];

for (const s of shards) {
  printjson(sh.addShard(s.id + '/' + s.hosts));
  sh.addShardToZone(s.id, s.zone);
}

// Main is the primary shard of the database, so unsharded collections (payroll) stay at Main.
printjson(sh.enableSharding(DB, 'shardMain'));

const appDb = db.getSiblingDB(DB);

// Unique indexes on the shard key must exist before the collection is sharded.
appDb.students.createIndex({ campus: 1, sid: 1 }, { unique: true });
appDb.courses.createIndex({ campus: 1, cid: 1 }, { unique: true });
appDb.faculty_public.createIndex({ site: 1, fid: 1 }, { unique: true });

const plan = [
  { ns: 'students',       key: { campus: 1, sid: 1 }, f1: 'campus', f2: 'sid' },
  { ns: 'enrollments',    key: { campus: 1, sid: 1 }, f1: 'campus', f2: 'sid' },
  { ns: 'courses',        key: { campus: 1, cid: 1 }, f1: 'campus', f2: 'cid' },
  { ns: 'faculty_public', key: { site: 1, fid: 1 },   f1: 'site',   f2: 'fid' }
];

// Zone ranges must be CONTIGUOUS. If a gap is left between two campuses, the chunk that covers
// the gap stays on the primary shard and every prefix query (for example "site = L") would also
// be sent to that shard. MinKey as the second key field closes the gaps.
function minKey() { try { return MinKey(); } catch (e) { return new MinKey(); } }
const order = ['F', 'L', 'M'];                 // campus values in sort order
const zoneOf = {}; shards.forEach(s => { zoneOf[s.campus] = s; });

for (const p of plan) {
  const full = DB + '.' + p.ns;
  printjson(sh.shardCollection(full, p.key));
  order.forEach((c, i) => {
    const lo = {}; lo[p.f1] = c; lo[p.f2] = minKey();
    const hi = {}; hi[p.f1] = (i + 1 < order.length) ? order[i + 1] : 'Z'; hi[p.f2] = minKey();
    sh.updateZoneKeyRange(full, lo, hi, zoneOf[c].zone);
  });
}

sh.startBalancer();

// Wait until the balancer has moved every campus range to its own shard.
const cfgdb = db.getSiblingDB('config');
function placed(p) {
  const coll = cfgdb.collections.findOne({ _id: DB + '.' + p.ns });
  if (!coll) return false;
  return shards.every(s => {
    const q = { uuid: coll.uuid };
    q['min.' + p.f1] = s.campus;
    const ch = cfgdb.chunks.findOne(q);
    return ch && ch.shard === s.id;
  });
}

const deadline = Date.now() + 300000;
while (!plan.every(placed)) {
  if (Date.now() > deadline) { print('WARNING: balancer did not finish within 5 minutes, check sh.status()'); break; }
  sleep(2000);
}

for (const p of plan) {
  const coll = cfgdb.collections.findOne({ _id: DB + '.' + p.ns });
  for (const s of shards) {
    const q = { uuid: coll.uuid };
    q['min.' + p.f1] = s.campus;
    const ch = cfgdb.chunks.findOne(q);
    print(DB + '.' + p.ns + ' campus ' + s.campus + ' -> ' + (ch ? ch.shard : 'NOT FOUND'));
  }
}
print('INIT COMPLETE');
