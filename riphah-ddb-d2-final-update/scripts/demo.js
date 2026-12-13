// Live demo (about 1 minute). Shows: the shards behind the router, the data distribution,
// one targeted query and one scatter-gather query.
const DB = 'riphah';
const appDb = db.getSiblingDB(DB);
const padR = (s, n) => String(s).padEnd(n);

print('');
print('1. THE CLUSTER: shards registered with the router');
db.adminCommand({ listShards: 1 }).shards.forEach(s =>
  print('   ' + padR(s._id, 17) + 'zone ' + padR((s.tags || []).join(','), 11) + s.host));

print('');
print('2. DISTRIBUTION: db.enrollments.getShardDistribution()');
try {
  const r = appDb.enrollments.getShardDistribution();
  printjson(r && r.value !== undefined ? r.value : r);
} catch (e) {
  print('getShardDistribution failed: ' + e.message);
}

function chain(n) {
  const out = [];
  while (n) {
    out.push(n.stage + (n.indexName ? ' [' + n.indexName + ']' : ''));
    n = n.inputStage || (n.inputStages && n.inputStages[0]);
  }
  return out.join(' > ');
}
function show(label, coll, filter) {
  print('');
  print(label);
  print('   db.' + coll + '.find(' + JSON.stringify(filter) + ').explain()');
  const ex = appDb.getCollection(coll).find(filter).explain('executionStats');
  const win = ex.queryPlanner.winningPlan;
  const shards = win.shards || [];
  print('   router stage: ' + win.stage + '    shards used: ' + shards.length + ' (' + shards.map(s => s.shardName).join(', ') + ')');
  shards.forEach(s => print('     ' + padR(s.shardName, 17) + chain(s.winningPlan)));
  return shards.length;
}
const n2 = show('3. TARGETED QUERY (Q2, the most frequent: one student, shard key campus + sid)', 'enrollments', { campus: 'L', sid: 15500 });
const n3 = show('4. SCATTER-GATHER QUERY (Q3, one course, no campus in the filter)', 'enrollments', { cid: 5 });
print('');
print('RESULT: Q2 reached ' + n2 + ' of 3 shards (targeted). Q3 reached ' + n3 + ' of 3 shards (scatter-gather).');
print('');
