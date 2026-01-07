const {
  createKafka,
  publishEvent,
  collectMessages,
} = require("../helpers/kafkaHelpers");
const createLogger = require("../helpers/logger");
jest.setTimeout(30000);

test(" test: discovery -> violations (1) + remediation (1)", async () => {
  const kafka = createKafka();
  const logger = createLogger("public-access-remediation.test");
  const ts = Date.now();
  const eventId = `evt-public-${ts}`;
  const assetId = `asset-${ts}`;

  const discoveryEvent = {
    event_id: `evt-public-${ts}`,
    timestamp: new Date().toISOString(),
    asset_id: assetId,
    asset_type: "S3_BUCKET",
    cloud_provider: "AWS",
    region: "us-east-1",
    discovered_by: "jest",
    metadata: {
      encryption_enabled: true,
      public_access: true,
      data_classification: "PII",
      tags: { owner: "team-a" },
    },
  };

  logger.info("starting collectors", {
    violationTopic: "dspm.policy.violation",
    remediationTopic: "dspm.remediation.requested",
  });
  // start collectors first so they don't miss messages
  const vioPromise = collectMessages(kafka, "dspm.policy.violation", {
    timeoutMs: 15000,
  });
  const remPromise = collectMessages(kafka, "dspm.remediation.requested", {
    timeoutMs: 15000,
  });

  // give consumers a short moment to join the group
  await new Promise((r) => setTimeout(r, 500));

  // now publish discovery event
  logger.info("publishing discovery event", { eventId, assetId });
  await publishEvent(kafka, "dspm.discovery.asset", discoveryEvent);

  // wait for the collection windows to complete
  const vioWindow = await vioPromise;
  const remWindow = await remPromise;

  const relatedViolations = vioWindow.filter(
    (v) => v.source_event_id === eventId
  );
  const relatedRemediations = remWindow.filter((r) => r.asset_id === assetId);
  logger.info("test collected results", {
    relatedViolations: relatedViolations.length,
    relatedRemediations: relatedRemediations.length,
  });

  // Assertions: expect one violation and one remediation for this input
  expect(relatedViolations.length).toBeGreaterThanOrEqual(1);
  expect(relatedRemediations.length).toBeGreaterThanOrEqual(1);
  expect(relatedRemediations[0].remediation_type).toBe("DISABLE_PUBLIC_ACCESS");

  // Additional checks to strengthen the assertion that remediation is correct:
  // 1) remediation references a violation event id (linking)
  expect(relatedRemediations[0].violation_event_id).toBeDefined();
  // 2) the referenced violation exists in the collected violations for this test
  expect(
    relatedViolations.some(
      (v) => v.event_id === relatedRemediations[0].violation_event_id
    )
  ).toBeTruthy();
  // 3) remediation metadata: priority should be HIGH for a public-access remediation
  expect(relatedRemediations[0].priority).toBe("HIGH");
  // 4) remediation should be assigned to the security team by convention
  expect(relatedRemediations[0].assigned_to).toBe("security-team");
});
