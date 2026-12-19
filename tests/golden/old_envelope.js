// Builds whole request bodies with the cct-databridge household mapper and envelope builder, for messages read from
// stdin, and prints each body as JSON.stringify gives it. Used only by tests/golden/compare_dry_run.py, with Node's
// permission model: read access to the cct-databridge folder and this folder, no write access anywhere.
//
//   node --experimental-permission --allow-fs-read=<cct>/* --allow-fs-read=<this dir>/* old_envelope.js <cct>
'use strict';
const path = require('node:path');

const cct = process.argv[2];
const nsr = path.join(cct, 'server', 'integrations', 'nsr');
const { buildHousehold } = require(path.join(nsr, 'household-mapper.js'));
const { buildEnvelope } = require(path.join(nsr, 'payload-builder.js'));

let input = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (c) => { input += c; });
process.stdin.on('end', () => {
  const req = JSON.parse(input);
  const out = req.messages.map((m) => {
    const built = m.households.map((h) => buildHousehold(h.serial, h.records,
      { now: m.timestamp_ms, maxMembers: req.max_members, allowSynthetic: req.allow_synthetic }));
    const failed = built.filter((b) => b.status !== 'READY').map((b) => ({ serial: b.household_serial, errors: b.errors }));
    if (failed.length) return { seq: m.seq, failed };
    const env = buildEnvelope({ messages: built.map((b) => b.message), format: m.format, messageId: m.message_id,
      timestamp: m.timestamp_ms, partnerId: req.partner_id, signature: req.signature });
    return { seq: m.seq, body: JSON.stringify(env) };
  });
  process.stdout.write(JSON.stringify(out));
});
