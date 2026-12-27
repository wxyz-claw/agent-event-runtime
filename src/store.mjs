import { createHash, randomUUID } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';
import { canonical, digest, diffEvidence, evaluatePredicate, isAuthoritativeObservation, normalizeObservation, sealEvent } from './sdk.mjs';

import { configSummary, normalizeConfig } from './configuration.mjs';
import { unknownOptions } from './options.mjs';

const openStates = new Set(['active', 'paused']);
const listedStates = new Set([...openStates, 'ready', 'canceled', 'deadline', 'error']);
// These physical SQL identifiers stay stable so existing v5 stores open without renaming or copying rows.
const manualFields = 'watch_id,operation_seq,revision,state,requested_ms,completed_ms,truth,coverage,code';
const controlsSchema = `
  CREATE TABLE watch_configs (
    watch_id TEXT PRIMARY KEY REFERENCES watches(watch_id), config TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1 CHECK(revision>0),
    delivery_enabled INTEGER GENERATED ALWAYS AS (json_extract(config,'$.delivery.enabled')) VIRTUAL
  );
  CREATE TABLE manual_checks (
    watch_id TEXT PRIMARY KEY REFERENCES watches(watch_id), operation_seq INTEGER NOT NULL,
    revision INTEGER NOT NULL, state TEXT NOT NULL CHECK(state IN ('queued','running','completed','superseded')),
    token TEXT, requested_ms INTEGER NOT NULL, completed_ms INTEGER, truth TEXT, coverage TEXT, code TEXT
  );
  ALTER TABLE outbox ADD COLUMN retry_jitter_ms INTEGER NOT NULL DEFAULT 0;
  INSERT INTO watch_configs(watch_id,config) SELECT watch_id,
    json_set(json_remove(definition,'$.request_id'),'$.version',1,'$.delivery',json('{"enabled":true}')) FROM watches;
`;
// v5 records when delivery settled and when a watch ended, so retention can prune
// settled history and finished watches without touching undelivered work.
const retentionSchema = `
  ALTER TABLE outbox ADD COLUMN settled_ms INTEGER;
  ALTER TABLE watches ADD COLUMN ended_ms INTEGER;
  ALTER TABLE watches ADD COLUMN pruned_through INTEGER NOT NULL DEFAULT 0;
  CREATE INDEX delivery_settled ON outbox(state,settled_ms);
  CREATE INDEX watch_ended ON watches(state,ended_ms);
`;
const terminalStates = ['ready','canceled','deadline','error'];
const settled = "('accepted')";
const APP_ID = 0x41575231;
const deliveryCodes = new Set(['accepted', 'route_unavailable', 'invalid_event', 'delivery_timeout',
  'transport_error', 'response_too_large', 'http_rejected', 'endpoint_gone', 'rate_limited', 'route_changed']);
const routeSchema = `CREATE TABLE delivery_routes (
  consumer_id TEXT PRIMARY KEY, fingerprint TEXT, paused INTEGER NOT NULL DEFAULT 0 CHECK(paused IN (0,1))
)`;
const schema = `
  CREATE TABLE watches (
    watch_id TEXT PRIMARY KEY, consumer_id TEXT NOT NULL, request_id TEXT NOT NULL,
    source_id TEXT NOT NULL, mode TEXT NOT NULL, definition TEXT NOT NULL, deadline_ms INTEGER,
    interval_ms INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'active', truth TEXT NOT NULL DEFAULT 'UNKNOWN',
    coverage TEXT, authority TEXT, code TEXT, sequence INTEGER NOT NULL DEFAULT 0,
    checkpoint TEXT NOT NULL DEFAULT '{"reads":0,"cursor":null}', next_read_ms INTEGER,
    collect_token TEXT, collect_until_ms INTEGER, UNIQUE(consumer_id,request_id)
  );
  CREATE INDEX watch_due ON watches(state,next_read_ms);
  CREATE INDEX watch_deadline ON watches(state,deadline_ms);
  CREATE TABLE events (
    event_id TEXT PRIMARY KEY, watch_id TEXT NOT NULL REFERENCES watches(watch_id),
    sequence INTEGER NOT NULL, body TEXT NOT NULL, UNIQUE(watch_id,sequence)
  );
  CREATE TABLE emitted (
    watch_id TEXT NOT NULL REFERENCES watches(watch_id), source_event_digest TEXT NOT NULL,
    payload_digest TEXT NOT NULL, PRIMARY KEY(watch_id,source_event_digest)
  );
  CREATE TABLE outbox (
    event_id TEXT PRIMARY KEY REFERENCES events(event_id), state TEXT NOT NULL DEFAULT 'pending',
    attempt INTEGER NOT NULL DEFAULT 0, next_ms INTEGER NOT NULL, token TEXT, lease_ms INTEGER, code TEXT,
    max_attempts INTEGER NOT NULL, retry_base_ms INTEGER NOT NULL, retry_cap_ms INTEGER NOT NULL
  );
  CREATE INDEX delivery_due ON outbox(state,next_ms);
`;

function validBound(n, min, max) {
  return Number.isSafeInteger(n) && n >= min && n <= max;
}

const STORE_OPTIONS = new Set(['maxSubscriptions','maxEventsPerSubscription','maxAttempts','leaseMs',
  'baseDelayMs','maxDelayMs','retryJitterMs']);

// Internal constructor for the fixed, sole-writer journal. Ordinary v5
// processes must never open a protected journal through legacy APIs.
const journal = Symbol();
const JOURNAL_ID = 0x41574a31;
export function markJournal(store) {
  store.db.exec(`PRAGMA application_id=${JOURNAL_ID}; PRAGMA user_version=1`);
}
export function journalStore(path, capacity, enroll, admit) {
  return new SubscriptionStore(path,{maxEventsPerSubscription:capacity + 1},{journal,enroll,admit});
}

export class SubscriptionStore {
  #admit;
  constructor(path, options = {}, mode) {
    if (unknownOptions(options,STORE_OPTIONS)) throw Error('invalid_request');
    const {maxSubscriptions = 512, maxEventsPerSubscription = 1024, maxAttempts = 6,
      leaseMs = 10000, baseDelayMs = 250, maxDelayMs = 60000, retryJitterMs = 0} = options;
    if (!validBound(maxSubscriptions, 1, 10000) || !validBound(maxEventsPerSubscription, 2, 10000) ||
        !validBound(retryJitterMs, 0, 60000) || !validBound(maxAttempts, 1, 32) || !validBound(leaseMs, 1, 600000) ||
        !validBound(baseDelayMs, 1, 600000) || !validBound(maxDelayMs, baseDelayMs, 3600000)) {
      throw Error('invalid_request');
    }
    Object.assign(this, {maxSubscriptions,maxEventsPerSubscription,maxAttempts,leaseMs,baseDelayMs,maxDelayMs,retryJitterMs});
    this.db = new DatabaseSync(path);
    try {
      this.db.exec('PRAGMA busy_timeout=2000');
      if (mode?.journal === journal) {
        this.#admit = mode.admit;
        this.db.exec('PRAGMA locking_mode=EXCLUSIVE');
      }
      this.transaction(() => {
        const {application_id} = this.one('PRAGMA application_id');
        const {user_version} = this.one('PRAGMA user_version');
        if (this.#admit) {
          const valid = mode.enroll ? application_id === APP_ID && user_version === 5
            : application_id === JOURNAL_ID && user_version === 1;
          if (!valid) throw Error('store_error');
          return;
        }
        if (application_id === APP_ID && user_version === 5) return;
        if (application_id === APP_ID && user_version === 4) {
          this.upgradeRetention();
          return;
        }
        if (application_id === APP_ID && [1,2].includes(user_version)) {
          if (user_version === 1) {
            this.db.exec(`ALTER TABLE outbox ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 6;
              ALTER TABLE outbox ADD COLUMN retry_base_ms INTEGER NOT NULL DEFAULT 250;
              ALTER TABLE outbox ADD COLUMN retry_cap_ms INTEGER NOT NULL DEFAULT 60000;`);
            this.run('UPDATE outbox SET max_attempts=?, retry_base_ms=?, retry_cap_ms=?',maxAttempts,baseDelayMs,maxDelayMs);
          }
          this.db.exec(routeSchema);
          this.db.exec('INSERT INTO delivery_routes(consumer_id) SELECT DISTINCT consumer_id FROM watches');
        } else if (application_id === 0 && user_version === 0 && !this.one('SELECT name FROM sqlite_schema LIMIT 1')) {
          this.db.exec(schema);
          this.db.exec(routeSchema);
          this.db.exec(`PRAGMA application_id=${APP_ID}`);
        } else if (application_id !== APP_ID || user_version !== 3) {
          throw Error('store_error');
        }
        this.db.exec(controlsSchema);
        this.upgradeRetention();
      });
      this.db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON');
    } catch {
      this.db.close();
      throw Error('store_error');
    }
  }

  // Existing settled rows and finished subscriptions start their retention clock at upgrade time.
  upgradeRetention() {
    const now = Date.now();
    this.db.exec(retentionSchema);
    this.run(`UPDATE outbox SET settled_ms=? WHERE state IN ${settled}`,now);
    this.run(`UPDATE watches SET ended_ms=? WHERE state IN (${terminalStates.map(() => '?').join(',')})`,now,...terminalStates);
    this.db.exec('PRAGMA user_version=5');
  }

  close() { this.db.close(); }
  one(sql, ...args) { return this.db.prepare(sql).get(...args); }
  run(sql, ...args) { return this.db.prepare(sql).run(...args); }

  transaction(fn, readOnly = false) {
    this.db.exec(readOnly ? 'BEGIN' : 'BEGIN IMMEDIATE');
    this.inTransaction = true;
    try {
      const result = fn();
      this.db.exec('COMMIT');
      return result;
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    } finally {
      this.inTransaction = false;
    }
  }

  create(definition, now, scheduled) {
    const encoded = canonical(definition);
    const {source_id,consumer_id,request_id,mode,deadline_ms,interval_ms} = definition;
    return this.transaction(() => {
      const existing = this.one('SELECT watch_id,definition FROM watches WHERE consumer_id=? AND request_id=?',consumer_id,request_id);
      if (existing) {
        if (existing.definition !== encoded) throw Error('request_conflict');
        return {subscription_id:existing.watch_id, created:false};
      }
      if (this.one('SELECT COUNT(*) AS n FROM watches').n >= this.maxSubscriptions) throw Error('capacity');
      const watch_id = randomUUID();
      this.run('INSERT OR IGNORE INTO delivery_routes(consumer_id) VALUES (?)',consumer_id);
      this.run(`INSERT INTO watches(watch_id,consumer_id,request_id,source_id,mode,definition,deadline_ms,interval_ms,next_read_ms)
        VALUES (?,?,?,?,?,?,?,?,?)`,watch_id,consumer_id,request_id,source_id,mode,encoded,deadline_ms,interval_ms,scheduled ? now : null);
      const {request_id: _requestId,...fields} = definition;
      this.run('INSERT INTO watch_configs(watch_id,config) VALUES (?,?)', watch_id, canonical(normalizeConfig({version:1,...fields})));
      return {subscription_id:watch_id, created:true};
    });
  }

  get(subscriptionId) {
    // The config revision, manual receipt and delivery counters describe one committed snapshot.
    if (this.inTransaction) return this.readStatus(subscriptionId);
    return this.transaction(() => this.readStatus(subscriptionId),true);
  }

  readStatus(subscriptionId) {
    const row = this.one(`SELECT watch_id,source_id,consumer_id,mode,state,sequence,truth,coverage,authority,code,
      next_read_ms,deadline_ms,json_extract(checkpoint,'$.reads') AS reads,pruned_through,config,revision,delivery_enabled
      FROM watches JOIN watch_configs USING(watch_id) WHERE watch_id=?`,subscriptionId);
    if (!row) throw Error('subscription_not_found');
    const delivery = {pending:0,running:0,accepted:0,dead:0};
    for (const item of this.db.prepare(`SELECT o.state,COUNT(*) AS n FROM outbox o JOIN events e USING(event_id)
      WHERE e.watch_id=? GROUP BY o.state`).all(subscriptionId)) delivery[item.state] = item.n;
    const failure = this.one(`SELECT o.code,e.event_id,e.sequence,o.attempt,o.max_attempts FROM outbox o JOIN events e USING(event_id)
      WHERE e.watch_id=? AND o.state='dead' ORDER BY e.sequence LIMIT 1`,subscriptionId);
    const next = this.one(`SELECT e.event_id,e.sequence,o.state,o.attempt,o.max_attempts,o.next_ms,o.lease_ms,o.code
      FROM outbox o JOIN events e USING(event_id) WHERE e.watch_id=? AND o.state NOT IN ${settled} ORDER BY e.sequence LIMIT 1`,subscriptionId);
    const retained = this.one('SELECT COUNT(*) AS n FROM events WHERE watch_id=?',subscriptionId).n;
    const route = this.one('SELECT paused FROM delivery_routes WHERE consumer_id=?',row.consumer_id);
    const {config,...status} = row;
    const {watch_id,...publicStatus} = status;
    return {...publicStatus,subscription_id:watch_id,retained_events:retained,config_version:1,configuration:configSummary(JSON.parse(config)),delivery_enabled:Boolean(row.delivery_enabled),
      manual_check:this.manualCheck(subscriptionId),delivery,delivery_paused:route.paused === 1,delivery_head:next ? {...next} : null,
      dead_letter:failure ? {...failure} : null};
  }

  manualCheck(subscriptionId) {
    const row = this.one(`SELECT ${manualFields} FROM manual_checks WHERE watch_id=?`,subscriptionId);
    if (!row) return null;
    const {watch_id,...fields} = row;
    return {...fields,subscription_id:watch_id};
  }

  controlRow(subscriptionId) {
    const row = this.one(`SELECT w.*,c.config,c.revision FROM watches w JOIN watch_configs c USING(watch_id)
      WHERE watch_id=?`,subscriptionId);
    if (!row) throw Error('subscription_not_found');
    const {watch_id,...fields} = row;
    return {...fields,subscription_id:watch_id};
  }

  list({after = '', limit = 20, state} = {}) {
    if (typeof after !== 'string' || after.length > 128 || !validBound(limit,1,50) ||
        (state !== undefined && !listedStates.has(state))) throw Error('invalid_request');
    const where = state === undefined ? '' : 'AND state=?';
    const args = state === undefined ? [after,limit+1] : [after,state,limit+1];
    const rows = this.db.prepare(`SELECT watch_id,source_id,consumer_id,mode,state,sequence,truth,coverage,
      authority,code,next_read_ms,deadline_ms,revision,delivery_enabled FROM watches JOIN watch_configs USING(watch_id)
      WHERE watch_id>? ${where} ORDER BY watch_id LIMIT ?`).all(...args);
    const has_more = rows.length > limit;
    const subscriptions = rows.slice(0,limit).map(({watch_id,...row}) => ({...row,subscription_id:watch_id,config_version:1,delivery_enabled:Boolean(row.delivery_enabled)}));
    return {subscriptions,has_more,next_cursor:has_more ? subscriptions.at(-1).subscription_id : null};
  }

  bump(subscriptionId) {
    this.run('UPDATE watch_configs SET revision=revision+1 WHERE watch_id=?',subscriptionId);
  }

  supersede(subscriptionId,now) {
    this.run(`UPDATE manual_checks SET state='superseded',token=NULL,completed_ms=?,code='superseded'
      WHERE watch_id=? AND state IN ('queued','running')`,now,subscriptionId);
  }

  setPaused(subscriptionId, revision, paused, scheduled, now) {
    this.expire(now,subscriptionId);
    return this.transaction(() => {
      const row = this.controlRow(subscriptionId);
      if (!openStates.has(row.state)) throw Error('subscription_terminal');
      if (row.revision !== revision) throw Error('revision_conflict');
      const state = paused ? 'paused' : 'active';
      if (row.state !== state) {
        this.run(`UPDATE watches SET state=?, next_read_ms=?, collect_token=NULL,collect_until_ms=NULL
          WHERE watch_id=?`,state,!paused && scheduled ? now : null,subscriptionId);
        this.supersede(subscriptionId,now);
        this.bump(subscriptionId);
      }
      return this.get(subscriptionId);
    });
  }

  edit(subscriptionId, revision, patch, scheduled, now) {
    this.expire(now,subscriptionId);
    return this.transaction(() => {
      const row = this.controlRow(subscriptionId);
      const changesObservation = ['predicate','interval_ms','deadline_ms'].some(key => Object.hasOwn(patch,key));
      if (!openStates.has(row.state) && changesObservation) throw Error('subscription_terminal');
      if (row.revision !== revision) throw Error('revision_conflict');
      const previous = JSON.parse(row.config);
      const config = normalizeConfig({...previous,...patch});
      if (canonical(config) === canonical(previous)) return this.get(subscriptionId);
      this.run('UPDATE watch_configs SET config=?,revision=revision+1 WHERE watch_id=?',canonical(config),subscriptionId);
      const predicateChanged = config.mode === 'until' && canonical(config.predicate) !== canonical(previous.predicate);
      if (predicateChanged || config.interval_ms !== previous.interval_ms || config.deadline_ms !== previous.deadline_ms) {
        const canSchedule = row.state === 'active' && scheduled;
        const wasDue = row.next_read_ms !== null && row.next_read_ms <= now;
        const due = predicateChanged || wasDue ? now :
          config.interval_ms !== previous.interval_ms ? now + config.interval_ms : row.next_read_ms;
        this.run(`UPDATE watches SET interval_ms=?,deadline_ms=?,next_read_ms=?,truth=?,
          collect_token=NULL,collect_until_ms=NULL WHERE watch_id=?`,config.interval_ms,config.deadline_ms,
          canSchedule ? due : null,predicateChanged ? 'UNKNOWN' : row.truth,subscriptionId);
        this.supersede(subscriptionId,now);
        if (config.deadline_ms !== null && config.deadline_ms <= now) this.terminal(row,'deadline','deadline_reached',now,false);
      }
      return this.get(subscriptionId);
    });
  }

  queueCheck(subscriptionId, revision, seq, scheduled, now) {
    // Expire before the command transaction so a rejected command cannot roll back a due deadline.
    this.expire(now,subscriptionId);
    return this.transaction(() => {
      const row = this.controlRow(subscriptionId);
      const previous = this.manualCheck(subscriptionId);
      if (seq === previous?.operation_seq) {
        if (revision !== previous.revision) throw Error('revision_conflict');
        return previous;
      }
      if (!openStates.has(row.state)) throw Error('subscription_terminal');
      if (revision !== row.revision) throw Error('revision_conflict');
      if (row.state === 'paused') throw Error('subscription_paused');
      if (!scheduled) throw Error('unsupported_control');
      if (seq !== (previous?.operation_seq ?? 0) + 1) throw Error('operation_conflict');
      if (previous?.state === 'queued' || previous?.state === 'running') throw Error('check_pending');
      this.run(`INSERT INTO manual_checks(watch_id,operation_seq,revision,state,requested_ms) VALUES (?,?,?,'queued',?)
        ON CONFLICT(watch_id) DO UPDATE SET operation_seq=excluded.operation_seq, revision=excluded.revision,
        requested_ms=excluded.requested_ms,state='queued',token=NULL,completed_ms=NULL,truth=NULL,coverage=NULL,code=NULL`,
        subscriptionId,seq,revision,now);
      this.run('UPDATE watches SET next_read_ms=? WHERE watch_id=?',now,subscriptionId);
      return this.manualCheck(subscriptionId);
    });
  }

  history(subscriptionId, {after_sequence = 0, limit = 20} = {}) {
    if (!validBound(after_sequence,0,Number.MAX_SAFE_INTEGER) || !validBound(limit,1,50)) throw Error('invalid_request');
    return this.transaction(() => this.readHistory(subscriptionId,after_sequence,limit),true);
  }

  readHistory(subscriptionId, after_sequence, limit) {
    const watch = this.one('SELECT pruned_through FROM watches WHERE watch_id=?',subscriptionId);
    if (!watch) throw Error('subscription_not_found');
    let bytes = 0;
    let next_sequence = after_sequence;
    let has_more = false;
    // Select the page boundaries before materializing immutable bodies. This
    // bounds both response bytes and temporary memory on every supported Node version.
    const sizes = this.db.prepare(`SELECT sequence,length(CAST(body AS BLOB)) AS bytes FROM events
      WHERE watch_id=? AND sequence>? ORDER BY sequence LIMIT ?`).all(subscriptionId,after_sequence,limit+1);
    for (const [index,row] of sizes.entries()) {
      if (index === limit || bytes + row.bytes > 64 * 1024 - 1024) {
        has_more = true;
        break;
      }
      next_sequence = row.sequence;
      bytes += row.bytes;
    }
    const events = this.db.prepare(`SELECT body FROM events WHERE watch_id=? AND sequence>? AND sequence<=?
      ORDER BY sequence`).all(subscriptionId,after_sequence,next_sequence).map(row => JSON.parse(row.body));
    // Retention removes settled history. A cursor at or below pruned_through skipped removed events.
    return {events,next_sequence,has_more,pruned_through:watch.pruned_through};
  }

  append(row, kind, evidence, now) {
    const sequence = row.sequence + 1;
    const event = sealEvent({version:2,event_id:randomUUID(),subscription_id:row.watch_id,sequence,kind,observed_at:now,evidence});
    const body = JSON.stringify(event);
    this.run('INSERT INTO events(event_id,watch_id,sequence,body) VALUES (?,?,?,?)',event.event_id,row.watch_id,sequence,body);
    const paused = this.one('SELECT paused FROM delivery_routes WHERE consumer_id=?',row.consumer_id).paused === 1;
    this.run(`INSERT INTO outbox(event_id,next_ms,state,code,max_attempts,retry_base_ms,retry_cap_ms)
      VALUES (?,?,?,?,?,?,?)`,event.event_id,now,paused ? 'paused' : 'pending',paused ? 'endpoint_gone' : null,
      this.maxAttempts,this.baseDelayMs,this.maxDelayMs);
    this.run('UPDATE watches SET sequence=? WHERE watch_id=?',sequence,row.watch_id);
  }

  terminal(row, kind, code, now, bump = true) {
    this.supersede(row.watch_id,now);
    if (bump) this.bump(row.watch_id);
    this.append(row,kind,code ? {code} : {},now);
    this.run(`UPDATE watches SET state=?,code=?,ended_ms=?,next_read_ms=NULL,collect_token=NULL,collect_until_ms=NULL
      WHERE watch_id=?`,kind,code,now,row.watch_id);
  }

  cancel(subscriptionId, now) {
    return this.transaction(() => {
      const row = this.one('SELECT * FROM watches WHERE watch_id=?',subscriptionId);
      if (!row) throw Error('subscription_not_found');
      if (openStates.has(row.state)) {
        if (row.deadline_ms !== null && now >= row.deadline_ms) this.terminal(row,'deadline','deadline_reached',now);
        else this.terminal(row,'canceled','canceled',now);
      }
      return this.get(subscriptionId);
    });
  }

  expire(now, subscriptionId = null) {
    return this.transaction(() => {
      const rows = subscriptionId === null
        ? this.db.prepare("SELECT * FROM watches WHERE state IN ('active','paused') AND deadline_ms<=? ORDER BY deadline_ms LIMIT 64").all(now)
        : this.db.prepare("SELECT * FROM watches WHERE state IN ('active','paused') AND deadline_ms<=? AND watch_id=?").all(now,subscriptionId);
      for (const row of rows) this.terminal(row,'deadline','deadline_reached',now);
      return rows.length;
    });
  }

  claimObservation(now, {subscriptionId = null, skipSources = [], force = false, leaseMs = this.leaseMs} = {}) {
    return this.transaction(() => {
      const terms = ["state='active'",'(deadline_ms IS NULL OR deadline_ms>?)','(collect_token IS NULL OR collect_until_ms<=?)'];
      const args = [now,now];
      if (!force) { terms.push('next_read_ms<=?'); args.push(now); }
      if (subscriptionId !== null) { terms.push('watch_id=?'); args.push(subscriptionId); }
      if (skipSources.length) {
        terms.push(`source_id NOT IN (${skipSources.map(() => '?').join(',')})`);
        args.push(...skipSources);
      }
      const row = this.one(`SELECT watch_id,source_id,mode,checkpoint FROM watches WHERE ${terms.join(' AND ')}
        ORDER BY next_read_ms, rowid LIMIT 1`,...args);
      if (!row) return null;
      const token = randomUUID();
      this.run('UPDATE watches SET collect_token=?,collect_until_ms=? WHERE watch_id=?',token,now+leaseMs,row.watch_id);
      this.run(`UPDATE manual_checks SET state='running',token=?
        WHERE watch_id=? AND state IN ('queued','running')`,token,row.watch_id);
      const {watch_id,...fields} = row;
      return {...fields,subscription_id:watch_id,checkpoint:JSON.parse(row.checkpoint),token};
    });
  }

  apply(claim, obs, now, scheduled = true) {
    return this.transaction(() => {
      const row = this.one("SELECT w.*,c.config FROM watches w JOIN watch_configs c USING(watch_id) WHERE watch_id=? AND collect_token=? AND state='active'",claim.subscription_id ?? claim.watch_id,claim.token);
      if (!row) return false;
      if (row.deadline_ms !== null && now >= row.deadline_ms) {
        this.terminal(row,'deadline','deadline_reached',now);
        return false;
      }
      return this.#record(row,claim.token,obs,now,scheduled);
    });
  }

  #full(id) {
    return this.one('SELECT COUNT(*) AS n FROM events WHERE watch_id=?',id).n >= this.maxEventsPerSubscription - 1;
  }

  #receipt(id,key) {
    return this.one('SELECT payload_digest FROM emitted WHERE watch_id=? AND source_event_digest=?',id,key);
  }

  // A push has no remote collection step. Serialize admission and publication in
  // one write transaction. A previous subscription status cannot prove receipt.
  acceptPush(sourceId, subscriptionId, observation, clock) {
    const obs = normalizeObservation(observation,'source_emitted');
    if (!isAuthoritativeObservation(obs) || !Object.hasOwn(obs,'value')) throw Error('invalid_observation');
    const key = digest(obs.source_event_id);
    const hash = digest(obs.value);
    const append = () => {
      const now = clock();
      const row = this.one("SELECT * FROM watches WHERE watch_id=? AND source_id=? AND mode='emitted'",
        subscriptionId,sourceId);
      if (!row) return 'gone';
      const prior = this.#receipt(subscriptionId,key);
      if (prior) return prior.payload_digest === hash ? 'duplicate' : 'conflict';
      if (!openStates.has(row.state) || (row.deadline_ms !== null && now >= row.deadline_ms)) return 'gone';
      // A sender can retry after resume, lease recovery or pruning. Never spend
      // the terminal slot or invalidate a live collector on a refused push.
      if (row.state === 'paused' || row.next_read_ms !== null || row.collect_until_ms > now ||
          this.#full(subscriptionId)) return 'busy';
      this.#record(row,null,obs,now,false);
      if (this.#receipt(subscriptionId,key)?.payload_digest !== hash) throw Error('store_error');
      return 'accepted';
    };
    return this.#admit ? this.#admit(append) : this.transaction(append);
  }

  #record(row, token, obs, now, scheduled) {
    const checkpoint = JSON.parse(row.checkpoint);
    checkpoint.reads++;
    let {coverage,authority,code = null} = obs;
    let truth = 'UNKNOWN';
    let kind = null;
    let evidence = {};
    let seenKey;
    let payloadHash;
    if (isAuthoritativeObservation(obs)) {
      payloadHash = digest(Object.hasOwn(obs,'value') ? obs.value : null);
      let advance = true;
      evidence = {source_digest:payloadHash};
      if (obs.evidence) evidence.observation = obs.evidence;
      if (row.mode === 'until') {
        truth = evaluatePredicate(obs.value,JSON.parse(row.config).predicate);
        if (truth === 'TRUE') kind = 'ready';
      } else if (row.mode === 'changes') {
        if (Object.hasOwn(checkpoint,'value')) {
          truth = digest(checkpoint.value) === payloadHash ? 'FALSE' : 'TRUE';
          if (truth === 'TRUE') {
            kind = 'changed';
            evidence.diff = diffEvidence(checkpoint.value,obs.value);
          }
        }
      } else {
        seenKey = digest(obs.source_event_id);
        const prior = this.#receipt(row.watch_id,seenKey);
        if (prior) {
          if (prior.payload_digest === payloadHash) {
            // A trusted reader may consume a replay at a new continuation position.
            // An unsolicited duplicate cannot move the reader's cursor.
            advance = scheduled;
            truth = 'FALSE';
          } else {
            advance = false;
            coverage = 'failed';
            code = 'source_invalid';
          }
        } else {
          truth = 'TRUE';
          kind = 'emitted';
          evidence.source_event_digest = seenKey;
        }
      }

      // Reserve one event slot for a terminal outcome, including explicit capacity exhaustion.
      // The limit counts retained events, so retention lets a long-lived watch continue.
      if (kind && kind !== 'ready' && this.#full(row.watch_id)) {
        this.terminal(row,'error','capacity',now);
        return false;
      }
      if (advance) {
        if (Object.hasOwn(obs,'cursor')) checkpoint.cursor = obs.cursor;
        if (row.mode !== 'emitted') checkpoint.value = obs.value;
      }
    } else if (!code) {
      code = coverage === 'failed' ? 'coverage_failed' : coverage === 'partial' ? 'coverage_partial' : 'advisory';
    }
    if (kind === 'emitted') this.run('INSERT INTO emitted VALUES (?,?,?)',row.watch_id,seenKey,payloadHash);
    if (kind) this.append(row,kind,evidence,now);
    const state = kind === 'ready' ? 'ready' : 'active';
    this.run(`UPDATE manual_checks SET state='completed',completed_ms=?,truth=?,coverage=?,code=?,token=NULL
      WHERE watch_id=? AND state='running' AND token=?`,now,truth,coverage,code,row.watch_id,token);
    if (state === 'ready') {
      this.bump(row.watch_id);
      this.supersede(row.watch_id,now);
    }
    const queued = this.one("SELECT 1 AS n FROM manual_checks WHERE watch_id=? AND state='queued'",row.watch_id);
    const due = queued ? now : now + row.interval_ms;
    this.run(`UPDATE watches SET checkpoint=?,coverage=?,authority=?,truth=?,code=?,state=?,next_read_ms=?,
      collect_token=NULL,collect_until_ms=NULL WHERE watch_id=?`,
      JSON.stringify(checkpoint),coverage,authority,truth,code,state,
      state === 'active' && scheduled ? due : null,row.watch_id);
    return true;
  }

  syncRoute(consumerId, fingerprint, now) {
    if (!/^[0-9a-f]{64}$/.test(fingerprint)) throw Error('invalid_request');
    const find = () => this.one('SELECT fingerprint,paused FROM delivery_routes WHERE consumer_id=?',consumerId);
    const known = find();
    if (!known || known.fingerprint === fingerprint) return;
    this.transaction(() => {
      const current = find();
      if (current.fingerprint === fingerprint) return;
      this.run('UPDATE delivery_routes SET fingerprint=?,paused=0 WHERE consumer_id=?',fingerprint,consumerId);
      if (current.fingerprint === null && !current.paused) return;
      // Invalidate leased work from the old destination. Preserve an ordinary retry's existing due time.
      this.run(`UPDATE outbox SET state='pending',attempt=0,token=NULL,lease_ms=NULL,
        next_ms=CASE WHEN state='pending' THEN next_ms ELSE ? END,code='route_changed'
        WHERE state IN ('pending','running','paused') AND event_id IN
        (SELECT e.event_id FROM events e JOIN watches w USING(watch_id) WHERE w.consumer_id=?)`,now,consumerId);
    });
  }

  resumeDelivery(consumerId, now) {
    return this.transaction(() => {
      const route = this.one('SELECT paused FROM delivery_routes WHERE consumer_id=?',consumerId);
      if (!route || !route.paused) return false;
      this.run('UPDATE delivery_routes SET paused=0 WHERE consumer_id=?',consumerId);
      this.run(`UPDATE outbox SET state='pending',attempt=0,token=NULL,lease_ms=NULL,next_ms=?,code='operator_resumed'
        WHERE state='paused' AND event_id IN
        (SELECT e.event_id FROM events e JOIN watches w USING(watch_id) WHERE w.consumer_id=?)`,now,consumerId);
      return true;
    });
  }

  claimDelivery(now, skipConsumers = []) {
    return this.transaction(() => {
      this.run(`UPDATE outbox SET state='dead',code='lease_expired',token=NULL,lease_ms=NULL
        WHERE state='running' AND lease_ms<=? AND attempt>=max_attempts`,now);
      const consumerFilter = skipConsumers.length
        ? `AND w.consumer_id NOT IN (${skipConsumers.map(() => '?').join(',')})` : '';
      const row = this.one(`SELECT e.event_id,e.watch_id,e.sequence,e.body,w.consumer_id,o.attempt,r.fingerprint AS route_ref
        FROM outbox o JOIN events e USING(event_id) JOIN watches w USING(watch_id) JOIN delivery_routes r USING(consumer_id)
        JOIN watch_configs c USING(watch_id) WHERE c.delivery_enabled=1 AND ((o.state='pending' AND o.next_ms<=?) OR (o.state='running' AND o.lease_ms<=?))
        AND NOT EXISTS (SELECT 1 FROM events p JOIN outbox prev USING(event_id)
          WHERE p.watch_id=e.watch_id AND p.sequence<e.sequence AND prev.state NOT IN ${settled})
        AND r.paused=0 ${consumerFilter} ORDER BY o.next_ms,e.rowid LIMIT 1`,now,now,...skipConsumers);
      if (!row) return null;
      const token = randomUUID();
      this.run(`UPDATE outbox SET state='running',attempt=attempt+1,token=?,lease_ms=?,
        max_attempts=CASE WHEN attempt=0 THEN ? ELSE max_attempts END,
        retry_base_ms=CASE WHEN attempt=0 THEN ? ELSE retry_base_ms END,
        retry_cap_ms=CASE WHEN attempt=0 THEN ? ELSE retry_cap_ms END,
        retry_jitter_ms=CASE WHEN attempt=0 THEN ? ELSE retry_jitter_ms END WHERE event_id=?`,
        token,now+this.leaseMs,this.maxAttempts,this.baseDelayMs,this.maxDelayMs,this.retryJitterMs,row.event_id);
      const {watch_id,...fields} = row;
      return {...fields,subscription_id:watch_id,attempt:row.attempt+1,token};
    });
  }

  finishDelivery(claim, {accepted,code,now,retryAfterMs = 0}) {
    if (!deliveryCodes.has(code) || typeof accepted !== 'boolean' || !Number.isSafeInteger(now) ||
        !validBound(retryAfterMs,0,3600000) || (code === 'accepted') !== accepted) throw Error('invalid_request');
    if (code === 'endpoint_gone') {
      return this.transaction(() => {
        const active = this.one(`SELECT w.consumer_id FROM outbox o JOIN events e USING(event_id) JOIN watches w USING(watch_id)
          WHERE o.event_id=? AND o.state='running' AND o.token=?`,claim.event_id,claim.token);
        if (!active) return false;
        this.run('UPDATE delivery_routes SET paused=1 WHERE consumer_id=?',active.consumer_id);
        this.run(`UPDATE outbox SET state='paused',token=NULL,lease_ms=NULL,code='endpoint_gone'
          WHERE state IN ('running','pending') AND event_id IN
          (SELECT e.event_id FROM events e JOIN watches w USING(watch_id) WHERE w.consumer_id=?)`,active.consumer_id);
        return true;
      });
    }
    if (code === 'route_changed') {
      return this.run(`UPDATE outbox SET state='pending',attempt=0,token=NULL,lease_ms=NULL,next_ms=?,code=?
        WHERE event_id=? AND state='running' AND token=?`,now,code,claim.event_id,claim.token).changes === 1;
    }
    const row = this.one(`SELECT attempt,max_attempts,retry_cap_ms,retry_base_ms,retry_jitter_ms FROM outbox
      WHERE event_id=? AND state='running' AND token=?`,claim.event_id,claim.token);
    if (!row) return false;
    const state = accepted ? 'accepted' : row.attempt >= row.max_attempts ? 'dead' : 'pending';
    const backoff = row.retry_base_ms * 2 ** (row.attempt-1);
    // Keep this derivation domain fixed: changing it would move persisted retry times after reopen.
    const jitter = row.retry_jitter_ms === 0 ? 0 : createHash('sha256')
      .update(`watch-retry-v1/${claim.event_id}/${row.attempt}`).digest().readUInt32BE() % (row.retry_jitter_ms + 1);
    const delay = Math.min(row.retry_cap_ms,Math.max(backoff + jitter,retryAfterMs));
    return this.run(`UPDATE outbox SET state=?,next_ms=?,code=?,token=NULL,lease_ms=NULL,settled_ms=?
      WHERE event_id=? AND state='running' AND token=?`,state,now+delay,code,accepted ? now : null,
      claim.event_id,claim.token).changes === 1;
  }

  // Operator recovery for exhausted deliveries. Each dead row on the watch returns to pending
  // with a fresh attempt budget under the current policy, in its original sequence order.
  // The event ID, digest and bytes are unchanged, so the receiver deduplicates a prior commit.
  redrive(subscriptionId, now, eventId = null) {
    return this.transaction(() => {
      if (!this.one('SELECT 1 FROM watches WHERE watch_id=?',subscriptionId)) throw Error('subscription_not_found');
      const filter = eventId === null ? '' : 'AND event_id=?';
      const args = eventId === null ? [now,subscriptionId] : [now,subscriptionId,eventId];
      const {changes} = this.run(`UPDATE outbox SET state='pending',attempt=0,token=NULL,lease_ms=NULL,next_ms=?,
        code='operator_redriven' WHERE state='dead' AND event_id IN (SELECT event_id FROM events WHERE watch_id=?) ${filter}`,
        ...args);
      if (eventId !== null && changes === 0) throw Error('not_dead_letter');
      return {redriven:changes,status:this.get(subscriptionId)};
    });
  }

  // Remove history whose delivery settled before the cutoff, then finished subscriptions whose
  // deliveries have all settled. Undelivered, dead and paused rows are never removed.
  // Each call does bounded work. Removing a finished subscription releases its request identity.
  prune(now, retentionMs, limit = 256) {
    if (!validBound(retentionMs,0,Number.MAX_SAFE_INTEGER) || !validBound(limit,1,10000)) throw Error('invalid_request');
    const cutoff = now - retentionMs;
    return this.transaction(() => {
      const subscriptions = this.db.prepare(`SELECT watch_id FROM watches w
        WHERE state IN (${terminalStates.map(() => '?').join(',')}) AND ended_ms<=?
        AND NOT EXISTS (SELECT 1 FROM events e JOIN outbox o USING(event_id)
          WHERE e.watch_id=w.watch_id AND (o.state NOT IN ${settled} OR o.settled_ms>?))
        ORDER BY ended_ms LIMIT ?`).all(...terminalStates,cutoff,cutoff,limit).map(row => row.watch_id);
      let events = 0;
      for (const subscriptionId of subscriptions) {
        this.run('DELETE FROM outbox WHERE event_id IN (SELECT event_id FROM events WHERE watch_id=?)',subscriptionId);
        events += this.run('DELETE FROM events WHERE watch_id=?',subscriptionId).changes;
        for (const table of ['emitted','manual_checks','watch_configs']) this.run(`DELETE FROM ${table} WHERE watch_id=?`,subscriptionId);
        this.run('DELETE FROM watches WHERE watch_id=?',subscriptionId);
      }
      const rows = this.db.prepare(`SELECT e.event_id,e.watch_id,e.sequence FROM outbox o JOIN events e USING(event_id)
        WHERE o.state IN ${settled} AND o.settled_ms<=? ORDER BY o.settled_ms LIMIT ?`).all(cutoff,limit);
      for (const row of rows) {
        this.run('DELETE FROM outbox WHERE event_id=?',row.event_id);
        this.run('DELETE FROM events WHERE event_id=?',row.event_id);
        this.run('UPDATE watches SET pruned_through=max(pruned_through,?) WHERE watch_id=?',row.sequence,row.watch_id);
      }
      return {subscriptions:subscriptions.length,events:events + rows.length};
    });
  }
}
