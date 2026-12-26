// Stable host-facing entry point. Importing it creates no store, timer or reader.
export {EventEngine, stateBinding} from './engine.mjs';
export {EventStore} from './store.mjs';
export {EventError, signature, verifyCallback, webhookPost} from './webhook.mjs';
export {dispatcher, serveStdio, defaultEngineBackend, listBackendEvents} from './protocol.mjs';
export {createCatalog, failureLane, receiptRule} from './catalog.mjs';
export {createProfile} from './profile.mjs';
export {createDeliveredEvents, DELIVERY_RECEIPT_TTL} from './delivered-events.mjs';
export {createDispositionModule, DISPOSITION_CONTRACT} from './dispositions.mjs';
export {SourceDeferredError, watchReadRetries} from './source-scheduling.mjs';
export {SourceRetryControl, failureFingerprint, submitRetry, readRetryReceipt} from './source-retry.mjs';
export {observationSource, previewObservation} from './observation-source.mjs';
export {canonical, digest as canonicalDigest, normalizeObservation, validatePredicate, evaluatePredicate, diffEvidence} from './sdk.mjs';
