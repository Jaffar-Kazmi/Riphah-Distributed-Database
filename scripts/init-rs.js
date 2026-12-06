// Initialise one replica set. Parameters arrive through environment variables:
//   RS_NAME, RS_HOSTS (comma separated host:port), RS_CONFIGSVR ("1" for the config servers)
// The first host gets priority 2 so it becomes the primary when everything is healthy.
const name = process.env.RS_NAME;
const hosts = process.env.RS_HOSTS.split(',');

let initiated = true;
try { rs.status(); } catch (e) { initiated = false; }

if (!initiated) {
  const cfg = {
    _id: name,
    members: hosts.map((h, i) => ({ _id: i, host: h, priority: i === 0 ? 2 : 1 }))
  };
  if (process.env.RS_CONFIGSVR === '1') cfg.configsvr = true;
  printjson(rs.initiate(cfg));
}

while (!db.hello().isWritablePrimary) { sleep(1000); }
print(name + ' has a primary: ' + db.hello().me);
