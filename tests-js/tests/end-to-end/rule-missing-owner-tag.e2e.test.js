const { setupJestDefaultTimeout, createTestContext, collectForDiscovery } = require('../../helpers/testBase');
const { scenarios } = require('../../helpers/fixtures');
const { validateViolationEvent } = require('../../helpers/validators');
setupJestDefaultTimeout(30000);

test('rule: missing owner tag -> LOW violation and no remediation', async () => {
  const { kafka, logger } = createTestContext('rule-missing-owner-tag.e2e');
  const discoveryEvent = scenarios.missingOwnerTag();

  const { relatedViolations, relatedRemediations } = await collectForDiscovery({ kafka, logger, discoveryEvent });

  const violation = relatedViolations.find(v => v.violation_type === 'MISSING_OWNER_TAG');
  expect(violation).toBeDefined();
  validateViolationEvent(violation, {
    violation_type: 'MISSING_OWNER_TAG',
    severity: 'LOW',
    asset_id: discoveryEvent.asset_id,
  });

  expect(relatedRemediations.length).toBe(0);

  
});
