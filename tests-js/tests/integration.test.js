const { createKafka, publishEvent, collectMessages } = require('../helpers/kafkaHelpers');
const createLogger = require('../helpers/logger');
jest.setTimeout(30000);

test('basic end-to-end: discovery -> violations (2) + remediation (1)', async () => {
  const kafka = createKafka();
  const logger = createLogger('integration.test');
  const eventId = `evt-test-${Date.now()}`;
  const assetId = `asset-${Date.now()}`;

  const discoveryEvent = {
    event_id: eventId,
    timestamp: new Date().toISOString(),
    asset_id: assetId,
    asset_type: 'S3_BUCKET',
    cloud_provider: 'AWS',
    region: 'us-east-1',
    discovered_by: 'jest',
    metadata: {
      encryption_enabled: false,
      public_access: false,
      data_classification: 'PII',
      tags: {}
    }
  };

  logger.info('starting collectors', { violationTopic: 'dspm.policy.violation', remediationTopic: 'dspm.remediation.requested' });
  // start collectors first so they don't miss messages
  const vioPromise = collectMessages(kafka, 'dspm.policy.violation', { timeoutMs: 15000 });
  const remPromise = collectMessages(kafka, 'dspm.remediation.requested', { timeoutMs: 15000 });

  // give consumers a short moment to join the group
  await new Promise(r => setTimeout(r, 500));

  // now publish discovery event
  logger.info('publishing discovery event', { eventId, assetId });
  await publishEvent(kafka, 'dspm.discovery.asset', discoveryEvent);

  // wait for the collection windows to complete
  const vioWindow = await vioPromise;
  const remWindow = await remPromise;

  const relatedViolations = vioWindow.filter(v => v.source_event_id === eventId);
  const relatedRemediations = remWindow.filter(r => r.asset_id === assetId);
  logger.info('test collected results', { relatedViolations: relatedViolations.length, relatedRemediations: relatedRemediations.length });

  // Assertions: expect two violations and one remediation for this input
  expect(relatedViolations.length).toBeGreaterThanOrEqual(2);
  expect(relatedRemediations.length).toBeGreaterThanOrEqual(1);
});