// Pre-demo check. Run it a few minutes before presenting (see DEMO.md):
//   docker compose run --rm --entrypoint bash init /scripts/preflight.sh
// It changes nothing. It prints PASS or FAIL for each thing the live demo depends on.
const DB = 'riphah';
const appDb = db.getSiblingDB(DB);
const EXPECTED = { students: 30000, enrollments: 240000, courses: 900, faculty_public: 3600, faculty_payroll: 1200 };
const ALL = Object.keys(EXPECTED);
const SHARDS = [
  { name: 'shardMain',       zone: 'MAIN',       members: ['m1', 'm2', 'm3'] },
  { name: 'shardLahore',     zone: 'LAHORE',     members: ['l1', 'l2', 'l3'] },
  { name: 'shardFaisalabad', zone: 'FAISALABAD', members: ['f1', 'f2', 'f3'] }
];
const CONFIG_MEMBERS = ['cfg1', 'cfg2', 'cfg3'];

let problems = 0;
const check = (ok, text, detail) => {
  print((ok ? '  PASS  ' : '  FAIL  ') + text + (detail ? '   (' + detail + ')' : ''));
  if (!ok) problems++;
};
const head = (t) => { print(''); print(t); };
const num = (n) => String(n).replace(/\B(?=(\d{3})+(?!\d))/g, ',');

// Note for editors: shell calls (new Mongo, runCommand, countDocuments) are kept in plain statements and
// loops, never inside .map() callbacks and never inside try/finally with a return. mongosh finishes such
// calls later, and the connection would be closed before they complete.
function roleOf(host, port) {
  const conn = new Mongo('mongodb://' + host + ':' + port + '/?directConnection=true&readPreference=secondaryPreferred');
  const h = conn.getDB('admin').runCommand({ hello: 1 });
  conn.close();
  return h.isWritablePrimary ? 'PRIMARY' : (h.secondary ? 'SECONDARY' : 'OTHER');
}
function rolesOf(hosts, port) {
  const roles = [];
  for (const m of hosts) {
    let r;
    try { r = roleOf(m, port); } catch (e) { r = 'ERROR'; }
    roles.push(r);
  }
  return roles;
}
function countsOf(host) {
  const conn = new Mongo('mongodb://' + host + ':27018/?directConnection=true&readPreference=secondaryPreferred');
  const adb = conn.getDB(DB);
  const counts = [];
  for (const c of ALL) counts.push(adb.getCollection(c).countDocuments({}));
  conn.close();
  return counts;
}
function shardsUsed(coll, filter) {
  const ex = appDb.getCollection(coll).find(filter).explain('queryPlanner');
  const win = ex.queryPlanner.winningPlan;
  return { stage: win.stage, n: (win.shards || []).length };
}

print('Pre-demo check, ' + new Date().toISOString());

head('1. Router and shards');
let listed = [];
try { listed = db.adminCommand({ listShards: 1 }).shards; } catch (e) { print('  listShards failed: ' + e.message); }
check(listed.length === 3, 'the router sees 3 shards', listed.map(s => s._id).join(', '));
for (const s of SHARDS) {
  const found = listed.find(x => x._id === s.name);
  check(!!found && (found.tags || []).indexOf(s.zone) >= 0, s.name + ' is registered in zone ' + s.zone);
}

head('2. Config servers');
{
  const roles = rolesOf(CONFIG_MEMBERS, 27019);
  check(roles.filter(r => r === 'PRIMARY').length === 1 && roles.filter(r => r === 'SECONDARY').length === 2,
        'cfgRS has 1 primary and 2 secondaries', CONFIG_MEMBERS.map((m, i) => m + ' ' + roles[i]).join(', '));
}

head('3. Replication inside each shard (counted on every member)');
for (const s of SHARDS) {
  const roles = rolesOf(s.members, 27018);
  check(roles.filter(r => r === 'PRIMARY').length === 1 && roles.filter(r => r === 'SECONDARY').length === 2,
        s.name + ' has 1 primary and 2 secondaries', s.members.map((m, i) => m + ' ' + roles[i]).join(', '));
  let rows = [];
  try { for (const m of s.members) rows.push(countsOf(m)); } catch (e) { rows = []; print('  could not read members of ' + s.name + ': ' + e.message); }
  const same = rows.length === 3 && rows.every(r => r.every((n, i) => n === rows[0][i]));
  check(same, s.name + ' members hold identical document counts',
        rows.length ? 'students ' + num(rows[0][0]) + ', enrollments ' + num(rows[0][1]) : 'no data');
}

head('4. Data through the router');
for (const c of ALL) {
  let n = -1;
  try { n = appDb.getCollection(c).countDocuments({}); } catch (e) { print('  count failed for ' + c + ': ' + e.message); }
  check(n === EXPECTED[c], c + ' has ' + num(EXPECTED[c]) + ' documents', 'found ' + num(n));
}
{
  let leftover = -1;
  try { leftover = appDb.enrollments.countDocuments({ semester: { $regex: '^BENCH-' } }); } catch (e) { print('  leftover check failed: ' + e.message); }
  check(leftover === 0, 'no leftover benchmark documents (a stopped benchmark leaves them behind)', 'found ' + leftover);
}

head('5. Routing the demo queries');
try {
  const q2 = shardsUsed('enrollments', { campus: 'L', sid: 15500 });
  check(q2.n === 1, 'Q2 (targeted) reaches 1 shard', q2.stage + ', ' + q2.n + ' shard(s)');
  const q3 = shardsUsed('enrollments', { cid: 5 });
  check(q3.n === 3, 'Q3 (scatter-gather) reaches 3 shards', q3.stage + ', ' + q3.n + ' shard(s)');
} catch (e) {
  check(false, 'explain queries ran', e.message);
}

print('');
if (problems === 0) {
  print('CLUSTER CHECK PASSED: the cluster is ready for the demo');
} else {
  print('CLUSTER CHECK FAILED: ' + problems + ' problem(s) above');
}
quit(problems === 0 ? 0 : 1);
