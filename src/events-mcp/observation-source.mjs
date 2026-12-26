import {
  digest,
  evaluatePredicate,
  isAuthoritativeObservation,
  normalizeObservation,
  validatePredicate,
} from './sdk.mjs';
import { EventError } from './webhook.mjs';
import { failureLane } from './catalog.mjs';
import { isSourceDeferred, MAX_SUBSCRIPTION_RECORDS } from './source-scheduling.mjs';

const CONTRACTS = new Set(['durable_ready', 'observe_change', 'source_emitted']);
const ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/u;
const MAX_SCOPES = 50;
const temporary = ['observation_unavailable', 'observation_incomplete', 'observation_unknown'];
const observationFailures = Object.freeze([
  failureLane(temporary, temporary), failureLane(['observation_conflict']),
]);
const own = Object.hasOwn;

function invalid() {
  throw new TypeError('invalid_observation_source');
}

function uncertain() {
  return new EventError(-32015, 'source_scan_uncertain');
}

function validCursor(value) {
  return typeof value === 'string' && value.length > 0 && value.length <= 128
    && Buffer.byteLength(value) <= 128;
}

function readCheckpoint(raw, binding) {
  if (raw === undefined || raw === null) return { version: 1, contract: binding };
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)
      || raw.version !== 1 || raw.contract !== binding
      || Object.keys(raw).some(key => !['version', 'contract', 'cursor', 'value_digest', 'matched'].includes(key))) {
    throw uncertain();
  }
  if (own(raw, 'cursor') && !validCursor(raw.cursor)) throw uncertain();
  if (own(raw, 'value_digest') && !/^[0-9a-f]{64}$/u.test(raw.value_digest)) throw uncertain();
  if (own(raw, 'matched') && typeof raw.matched !== 'boolean') throw uncertain();
  return structuredClone(raw);
}

function checkpointCursor(checkpoint, observation) {
  if (observation.cursor !== undefined) checkpoint.cursor = observation.cursor;
}

function sourceRecord(id, version) {
  return { id, version };
}

function mapRecordId(id, scope, sourceEventId) {
  return digest(['observation_source_event_v1', id, scope, sourceEventId]);
}

function projectObservation(contract, predicate, observation, subscription, checkpoint, sourceId, scope) {
  if (!isAuthoritativeObservation(observation)) throw new EventError(-32015, 'observation_incomplete');
  const rows = [];
  const next = { ...checkpoint };
  checkpointCursor(next, observation);

  if (contract === 'durable_ready') {
    const truth = evaluatePredicate(observation.value, predicate);
    if (truth === 'UNKNOWN') throw new EventError(-32015, 'observation_unknown');
    if (truth === 'TRUE' && next.matched !== true) {
      rows.push(sourceRecord('ready', digest(['durable_ready', sourceId, scope, digest(predicate)])));
      next.matched = true;
    }
    return { rows, checkpoint: next };
  }

  if (contract === 'observe_change') {
    const current = digest(observation.value);
    if (next.value_digest !== current) {
      next.value_digest = current;
      rows.push(sourceRecord('value', current));
    }
    return { rows, checkpoint: next };
  }

  const eventId = mapRecordId(sourceId, scope, observation.source_event_id);
  const payload = digest(own(observation, 'value') ? [observation.value] : []);
  const retained = subscription.records?.[eventId];
  if (retained !== undefined && retained !== payload) throw new EventError(-32015, 'observation_conflict');
  if (retained === undefined) {
    // Refuse only this enrollment before the global transaction. A replay
    // already in the ledger remains safe even when the ledger is full.
    if (Object.keys(subscription.records ?? {}).length >= MAX_SUBSCRIPTION_RECORDS) {
      throw new EventError(-32015, 'state_budget_exhausted');
    }
    rows.push(sourceRecord(eventId, payload));
  }
  return { rows, checkpoint: next };
}

/**
 * Adapt the small public observation contract to the Events snapshot contract.
 * `read(scope, {checkpoint, signal, now, subscriptionId})` is called separately
 * for each subscription because each subscription owns its own cursor/baseline.
 */
export function observationSource({ id, scopeKey, scopes, pollMs, authorize, read, contract, predicate } = {}) {
  if (typeof id !== 'string' || !/^[a-z][a-z0-9-]{0,31}$/u.test(id)
      || typeof scopeKey !== 'string' || !/^[a-z][a-z0-9_]{0,31}$/u.test(scopeKey)
      || ['source', 'record_id', 'version', 'change_type', 'observed_at'].includes(scopeKey)
      || !Array.isArray(scopes) || scopes.length < 1 || scopes.length > MAX_SCOPES
      || scopes.some(scope => typeof scope !== 'string' || !ID.test(scope)) || new Set(scopes).size !== scopes.length
      || !Number.isSafeInteger(pollMs) || pollMs < 60_000 || pollMs > 86_400_000
      || typeof authorize !== 'function' || typeof read !== 'function' || !CONTRACTS.has(contract)) invalid();
  if ((contract === 'durable_ready') !== (predicate !== undefined)) invalid();
  let normalizedPredicate;
  if (predicate !== undefined) {
    try { normalizedPredicate = validatePredicate(predicate); }
    catch { invalid(); }
  }
  const binding = `observation_v1_${digest({ contract, predicate: normalizedPredicate ?? null })}`;
  // An advisory scheduling hint only. Durable progress is always reconstructed
  // from the host checkpoints, including after restart or cancellation.
  const resumeAt = new Map();
  const source = {
    id,
    scopeKey,
    scopes: Object.freeze([...scopes]),
    pollMs,
    recordType: contract === 'durable_ready' ? 'ready' : contract === 'observe_change' ? 'change' : 'occurrence',
    contract: binding,
    failures: observationFailures,
    allowPendingRetry: reason => contract === 'source_emitted' &&
      (reason === 'state_budget_exhausted' || reason === 'observation_conflict'),
    independentSubscriptions: true,
    ...(contract === 'observe_change' ? { changeKind: 'modified' } : { firstObservation: 'emit', changeKind: 'created' }),
    async authorize(scope, options = {}) {
      if (!source.scopes.includes(scope)) throw new EventError(-32012, 'scope_forbidden');
      return authorize(scope, options);
    },
    async snapshot(scope, { subscriptions, signal, now = Date.now, readWithinBudget, allowPartial = false } = {}) {
      if (!source.scopes.includes(scope) || !Array.isArray(subscriptions) || subscriptions.length < 1) throw uncertain();
      const bySubscription = {};
      const checkpoints = {};
      const failures = new Map();
      const start = subscriptions.findIndex(sub => sub.id === resumeAt.get(scope));
      const ordered = start > 0 ? [...subscriptions.slice(start), ...subscriptions.slice(0, start)] : subscriptions;
      resumeAt.delete(scope);
      for (const subscription of ordered) {
        if (signal?.aborted) throw new EventError(-32015, 'source_cancelled');
        try {
          const previous = readCheckpoint(subscription.checkpoint?.observation_source, binding);
          if (contract === 'durable_ready' && previous.matched === true) {
            bySubscription[subscription.id] = [];
            checkpoints[subscription.id] = structuredClone(subscription.checkpoint);
            continue;
          }
          let raw;
          try {
            const observe = readSignal => read(scope, {
              checkpoint: previous.cursor === undefined ? null : previous.cursor,
              signal: readSignal,
              now: typeof now === 'function' ? now() : now,
              subscriptionId: subscription.id,
            });
            raw = await (readWithinBudget ? readWithinBudget(observe) : observe(signal));
          } catch (error) {
            if (signal?.aborted) throw new EventError(-32015, 'source_cancelled');
            if (isSourceDeferred(error) || error instanceof EventError) throw error;
            throw new EventError(-32015, 'observation_unavailable');
          }
          let observation;
          try { observation = normalizeObservation(raw, contract); }
          catch { throw uncertain(); }
          const projected = projectObservation(contract, normalizedPredicate, observation, subscription, previous, id, scope);
          bySubscription[subscription.id] = projected.rows;
          checkpoints[subscription.id] = { contract: binding, observation_source: projected.checkpoint };
        } catch (error) {
          if (signal?.aborted) throw new EventError(-32015, 'source_cancelled');
          if (subscriptions.length === 1 && !allowPartial) throw error;
          // The engine consumes only allowlisted diagnostics from these local
          // errors. Never put errors into the cursor or the delivery envelope.
          if (isSourceDeferred(error) && !resumeAt.has(scope)) resumeAt.set(scope, subscription.id);
          failures.set(subscription.id, error);
        }
      }
      if (failures.size) return { complete: false, bySubscription, checkpoints, failures };
      return { complete: true, bySubscription, checkpoints };
    },
    validateCheckpoint(checkpoint, records) {
      if (!checkpoint || typeof checkpoint !== 'object' || Array.isArray(checkpoint)
          || checkpoint.contract !== binding || Object.keys(checkpoint).some(key => key !== 'contract' && key !== 'observation_source')) throw uncertain();
      if (!checkpoint.observation_source) throw uncertain();
      const saved = readCheckpoint(checkpoint.observation_source, binding);
      if (contract === 'observe_change') {
        if (!saved.value_digest || saved.value_digest !== records.value) throw uncertain();
      } else if (own(saved, 'value_digest')) throw uncertain();
      if (contract === 'durable_ready') {
        if ((saved.matched === true) !== own(records, 'ready')) throw uncertain();
      } else if (own(saved, 'matched')) throw uncertain();
    },
  };
  return Object.freeze(source);
}

/** Return preview metadata without retaining or exposing the observed value. */
export function previewObservation(raw, { contract, predicate } = {}) {
  if (!CONTRACTS.has(contract) || (contract === 'durable_ready') !== (predicate !== undefined)) invalid();
  let observation;
  let normalizedPredicate;
  try {
    observation = normalizeObservation(raw, contract);
    if (predicate !== undefined) normalizedPredicate = validatePredicate(predicate);
  } catch {
    return { coverage: 'failed', authority: 'advisory', truth: 'UNKNOWN', code: 'source_invalid' };
  }
  const truth = contract === 'durable_ready' && isAuthoritativeObservation(observation)
    ? evaluatePredicate(observation.value, normalizedPredicate) : 'UNKNOWN';
  return {
    coverage: observation.coverage,
    authority: observation.authority,
    truth,
    code: observation.code ?? null,
  };
}
