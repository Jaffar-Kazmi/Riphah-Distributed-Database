// Lists every chunk (key range and shard) of students and enrollments.
// Run:  docker compose run --rm --entrypoint mongosh init --quiet --host mongos --file /scripts/chunks.js
const cfg = db.getSiblingDB('config');
for (const c of ['students', 'enrollments']) {
  const meta = cfg.collections.findOne({ _id: 'riphah.' + c });
  print('riphah.' + c);
  cfg.chunks.find({ uuid: meta.uuid }).sort({ min: 1 }).forEach(ch =>
    print('  ' + String(ch.shard).padEnd(17) + EJSON.stringify(ch.min) + '  to  ' + EJSON.stringify(ch.max)));
}
