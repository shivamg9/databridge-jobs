// Runs the cct-databridge household mapper on households read from stdin and prints its results as JSON.
// Used only by tests/golden/test_golden_mapper.py, with Node's permission model: read access to the cct-databridge
// folder and this folder, no write access anywhere. Nothing is installed or written in cct-databridge.
//
//   node --experimental-permission --allow-fs-read=<cct>/* --allow-fs-read=<this dir>/* old_mapper.js <cct>
'use strict';
const path = require('node:path');

const cct = process.argv[2];
const { buildHousehold } = require(path.join(cct, 'server', 'integrations', 'nsr', 'household-mapper.js'));

let input = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (c) => { input += c; });
process.stdin.on('end', () => {
  const req = JSON.parse(input);
  const out = req.households.map((h) => {
    const r = buildHousehold(h.serial, h.records, { now: req.now, maxMembers: req.max_members, allowSynthetic: req.allow_synthetic });
    return { household_serial: r.household_serial, status: r.status, errors: r.errors, warnings: r.warnings,
      record_ids: r.record_ids, message: r.message, content_hash: r.content_hash,
      synthetic: r.synthetic === undefined ? null : r.synthetic,
      message_json: r.message ? JSON.stringify(r.message) : null };
  });
  process.stdout.write(JSON.stringify(out));
});
