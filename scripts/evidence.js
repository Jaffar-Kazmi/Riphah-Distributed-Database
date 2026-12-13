// Deliverable 2 evidence. Runs against mongos (see scripts/evidence.sh).
//   1. data per shard           2. chunks per shard        3. getShardDistribution() output
//   4. replication in a shard   5. query routing (explain)
const DB = 'riphah';
const appDb = db.getSiblingDB(DB);
const cfg = db.getSiblingDB('config');
const SHARDS = [
  { name: 'shardMain',       members: ['m1', 'm2', 'm3'] },
  { name: 'shardLahore',     members: ['l1', 'l2', 'l3'] },
  { name: 'shardFaisalabad', members: ['f1', 'f2', 'f3'] }
];
const SHARDED = ['students', 'enrollments', 'courses', 'faculty_public'];
const ALL = SHARDED.concat(['faculty_payroll']);

const head = (t) => { print(''); print('='.repeat(78)); print(t); print('='.repeat(78)); };
const num = (n) => String(n).replace(/\B(?=(\d{3})+(?!\d))/g, ',');
const mb = (b) => (b / 1048576).toFixed(2) + ' MB';
const pct = (a, b) => (b ? (100 * a / b).toFixed(1) : '0.0') + '%';
const padL = (s, n) => String(s).padStart(n);
const padR = (s, n) => String(s).padEnd(n);

print('Deliverable 2 evidence for database "' + DB + '", generated ' + new Date().toISOString());

// ---------------------------------------------------------------- 1
head('1. DATA PER SHARD (one row per shard, read from $collStats through mongos)');
print('Campus sizes in the brief: Main 50%, Lahore 30%, Faisalabad 20%.');
for (const c of ALL) {
  const meta = cfg.collections.findOne({ _id: DB + '.' + c });
  print('');
  print(DB + '.' + c + (meta ? '   shard key ' + JSON.stringify(meta.key) : '   (not sharded, lives on the primary shard)'));
  const rows = appDb.getCollection(c).aggregate([{ $collStats: { storageStats: {} } }]).toArray();
  rows.sort((a, b) => (a.shard < b.shard ? -1 : 1));
  const totDocs = rows.reduce((a, r) => a + r.storageStats.count, 0);
  const totSize = rows.reduce((a, r) => a + r.storageStats.size, 0);
  print('  ' + padR('shard', 18) + padL('documents', 11) + padL('% docs', 9) + padL('data', 12) + padL('% data', 9));
  rows.forEach(r => print('  ' + padR(r.shard, 18) + padL(num(r.storageStats.count), 11) +
    padL(pct(r.storageStats.count, totDocs), 9) + padL(mb(r.storageStats.size), 12) +
    padL(pct(r.storageStats.size, totSize), 9)));
  print('  ' + padR('total', 18) + padL(num(totDocs), 11) + padL('100.0%', 9) + padL(mb(totSize), 12) + padL('100.0%', 9));
}

// ---------------------------------------------------------------- 2
head('2. CHUNKS PER SHARD (from config.chunks)');
for (const c of SHARDED) {
  const meta = cfg.collections.findOne({ _id: DB + '.' + c });
  const rows = cfg.chunks.aggregate([
    { $match: { uuid: meta.uuid } },
    { $group: { _id: '$shard', chunks: { $sum: 1 } } },
    { $sort: { _id: 1 } }
  ]).toArray();
  print(padR(c, 16) + rows.map(r => r._id + ' = ' + r.chunks).join('     '));
}

// ---------------------------------------------------------------- 3
head('3. getShardDistribution() OUTPUT');
for (const c of ['students', 'enrollments']) {
  print('');
  print('db.' + c + '.getShardDistribution()');
  try {
    const r = appDb.getCollection(c).getShardDistribution();
    printjson(r && r.value !== undefined ? r.value : r);
  } catch (e) {
    print('getShardDistribution failed: ' + e.message);
  }
}

// ---------------------------------------------------------------- 4
head('4. REPLICATION INSIDE EACH SHARD (documents counted on every member, connected to that member directly)');
let everythingMatches = true;
for (const s of SHARDS) {
  print('');
  print(s.name);
  print('  ' + padR('member', 8) + padR('role', 11) + ALL.map(c => padL(c, 16)).join(''));
  const per = [];
  for (const m of s.members) {
    let row;
    try {
      const conn = new Mongo('mongodb://' + m + ':27018/?directConnection=true&readPreference=secondaryPreferred');
      const hello = conn.getDB('admin').runCommand({ hello: 1 });
      const role = hello.isWritablePrimary ? 'PRIMARY' : (hello.secondary ? 'SECONDARY' : 'OTHER');
      const adb = conn.getDB(DB);
      row = { m: m, role: role, counts: ALL.map(c => adb.getCollection(c).countDocuments({})) };
      conn.close();
    } catch (e) {
      row = { m: m, role: 'ERROR', counts: ALL.map(() => 'n/a'), err: e.message };
    }
    per.push(row);
    print('  ' + padR(row.m, 8) + padR(row.role, 11) + row.counts.map(n => padL(typeof n === 'number' ? num(n) : n, 16)).join(''));
    if (row.err) print('    error: ' + row.err);
  }
  const ok = per.every(r => r.role !== 'ERROR' && r.counts.every((n, i) => n === per[0].counts[i]));
  everythingMatches = everythingMatches && ok;
  print('  ' + (ok ? 'MATCH: the three members hold identical document counts in every collection'
                   : 'MISMATCH: see the counts above'));
  try {
    const conn = new Mongo('mongodb://' + s.members[0] + ':27018/?directConnection=true&readPreference=secondaryPreferred');
    const st = conn.getDB('admin').runCommand({ replSetGetStatus: 1 });
    st.members.forEach(mm => print('  rs.status: ' + padR(mm.name, 10) + padR(mm.stateStr, 11) + 'optime ' + mm.optimeDate.toISOString()));
    conn.close();
  } catch (e) {
    print('  rs.status failed: ' + e.message);
  }
}
print('');
print('REPLICATION RESULT: ' + (everythingMatches ? 'all 9 shard members match their shard peers' : 'a mismatch was found'));

// ---------------------------------------------------------------- 5
head('5. QUERY ROUTING (explain with executionStats, run through mongos)');
function chain(n) {
  const out = [];
  while (n) {
    out.push(n.stage + (n.indexName ? ' [' + n.indexName + ']' : ''));
    n = n.inputStage || (n.inputStages && n.inputStages[0]);
  }
  return out.join(' > ');
}
function explainQuery(label, coll, filter) {
  print('');
  print(label);
  print('  query : db.' + coll + '.find(' + JSON.stringify(filter) + ')');
  const ex = appDb.getCollection(coll).find(filter).explain('executionStats');
  const win = ex.queryPlanner.winningPlan;
  const shards = win.shards || [];
  const es = ex.executionStats;
  print('  router stage : ' + win.stage);
  print('  shards used  : ' + shards.length + ' (' + shards.map(s => s.shardName).join(', ') + ')');
  shards.forEach(s => print('    ' + padR(s.shardName, 17) + chain(s.winningPlan)));
  print('  documents returned ' + es.nReturned + ', keys examined ' + es.totalKeysExamined +
        ', documents examined ' + es.totalDocsExamined + ', server time ' + es.executionTimeMillis + ' ms');
  return shards.length;
}
const n2 = explainQuery('Q2 student schedule (targeted, the most frequent query: campus and sid are the shard key)', 'enrollments', { campus: 'L', sid: 15500 });
const n4 = explainQuery('Q4 faculty directory at Lahore (targeted: site is the shard key prefix)', 'faculty_public', { site: 'L' });
const n1 = explainQuery('Q1 low CGPA at Faisalabad (targeted: campus is the shard key prefix)', 'students', { campus: 'F', cgpa: { $lt: 2.0 } });
const n3 = explainQuery('Q3 course roster (scatter-gather: course id alone is not a prefix of the shard key)', 'enrollments', { cid: 5 });
print('');
print('ROUTING RESULT: Q2 -> ' + n2 + ' shard, Q4 -> ' + n4 + ' shard, Q1 -> ' + n1 + ' shard, Q3 -> ' + n3 + ' shards');
print('END OF EVIDENCE');
