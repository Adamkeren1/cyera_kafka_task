const { createKafka, publishEvent, collectMessages } = require('./kafkaHelpers');
const createLogger = require('./logger');

const DEFAULT_JOIN_DELAY_MS = 400;
const DEFAULT_COLLECT_TIMEOUT_MS = 7000;
const VIOLATION_TOPIC = 'dspm.policy.violation';
const REMEDIATION_TOPIC = 'dspm.remediation.requested';

function setupJestDefaultTimeout(ms = 30000) {
  try { jest.setTimeout(ms); } catch (_) { /* ignore outside jest */ }
}

function generateIds(prefix = '') {
  const ts = Date.now();
  return {
    ts,
    eventId: `evt-${prefix ? prefix + '-' : ''}${ts}`,
    assetId: `asset-${prefix ? prefix + '-' : ''}${ts}`,
  };
}

function createTestContext(name = 'e2e') {
  const kafka = createKafka();
  const logger = createLogger(name);
  return { kafka, logger };
}

async function collectForDiscovery({
  kafka,
  logger,
  discoveryEvent,
  joinDelayMs = DEFAULT_JOIN_DELAY_MS,
  timeoutMs = DEFAULT_COLLECT_TIMEOUT_MS,
}) {
  logger.info('starting collectors', { violationTopic: VIOLATION_TOPIC, remediationTopic: REMEDIATION_TOPIC });
  const vioPromise = collectMessages(kafka, VIOLATION_TOPIC, { timeoutMs });
  const remPromise = collectMessages(kafka, REMEDIATION_TOPIC, { timeoutMs });

  await new Promise((r) => setTimeout(r, joinDelayMs));
  const eventId = discoveryEvent.event_id;
  const assetId = discoveryEvent.asset_id;
  logger.info('publishing discovery event', { eventId, assetId });
  await publishEvent(kafka, 'dspm.discovery.asset', discoveryEvent);

  const vioWindow = await vioPromise;
  const remWindow = await remPromise;

  const relatedViolations = vioWindow.filter((v) => v.source_event_id === eventId);
  const relatedRemediations = remWindow.filter((r) => r.asset_id === assetId);
  logger.info('collection complete', { relatedViolations: relatedViolations.length, relatedRemediations: relatedRemediations.length });

  return { relatedViolations, relatedRemediations, vioWindow, remWindow };
}

module.exports = {
  setupJestDefaultTimeout,
  generateIds,
  createTestContext,
  collectForDiscovery,
  DEFAULT_JOIN_DELAY_MS,
  DEFAULT_COLLECT_TIMEOUT_MS,
  VIOLATION_TOPIC,
  REMEDIATION_TOPIC,
};
