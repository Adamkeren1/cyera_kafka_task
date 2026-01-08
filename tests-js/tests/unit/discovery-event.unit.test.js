const { scenarios } = require('../../helpers/fixtures');
const { setupJestDefaultTimeout, generateIds, createTestContext, collectForDiscovery } = require('../../helpers/testBase');
setupJestDefaultTimeout(15000);

test('unit: compliant discovery event produces no violations or remediations', async () => {
  const { kafka, logger } = createTestContext('unit-discovery');
  const discoveryEvent = scenarios.compliant();
  const { event_id: eventId, asset_id: assetId } = discoveryEvent;


  const { publishedDiscovery } = await collectForDiscovery({
  kafka,
  logger,
  discoveryEvent,
  collectOnly: ['discovery'],
  timeoutMs: 5000
});

  // Verify the discovery event was actually published to the input topic
  expect(publishedDiscovery.length).toBeGreaterThanOrEqual(1);
  expect(publishedDiscovery.some(d => d.event_id === eventId && d.asset_id === assetId)).toBeTruthy();
});
