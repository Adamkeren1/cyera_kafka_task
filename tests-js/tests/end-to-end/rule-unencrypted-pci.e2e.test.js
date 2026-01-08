const { setupJestDefaultTimeout, createTestContext, collectForDiscovery } = require('../../helpers/testBase');
const { scenarios } = require('../../helpers/fixtures');
const { validateViolationEvent, validateRemediationEvent, validateEventCorrelation } = require('../../helpers/validators');
setupJestDefaultTimeout(30000);

test('rule: unencrypted PCI -> CRITICAL violation + ENABLE_ENCRYPTION remediation', async () => {
  const { kafka, logger } = createTestContext('rule-unencrypted-pci.e2e');
  const discoveryEvent = scenarios.unencryptedPCI();

  const { relatedViolations, relatedRemediations } = await collectForDiscovery({ kafka, logger, discoveryEvent });

  const violation = relatedViolations.find(v => v.severity === 'CRITICAL');
  expect(violation).toBeDefined();
  validateViolationEvent(violation, {
    severity: 'CRITICAL',
    asset_id: discoveryEvent.asset_id,
  });

  const remediation = relatedRemediations.find(r => r.remediation_type === 'ENABLE_ENCRYPTION');
  expect(remediation).toBeDefined();
  validateRemediationEvent(remediation, {
    remediation_type: 'ENABLE_ENCRYPTION',
  });

  validateEventCorrelation(discoveryEvent, violation, remediation);
});
