const { Kafka, logLevel, Partitioners } = require('kafkajs');

// Silence partitioner warning from KafkaJS (optional)
process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1';

const createLogger = require('./logger');

function createKafka(brokers = ['localhost:9092'], clientId = 'tests-js') {
  const logger = createLogger('createKafka');
  logger.info('creating Kafka client', { brokers, clientId });
  const kafka = new Kafka({
    clientId,
    brokers,
    logLevel: logLevel.WARN,
  });
  // silence the partitioner warning in environments where we explicitly set a legacy partitioner
  process.env.KAFKAJS_NO_PARTITIONER_WARNING = '1';
  return kafka;
}

function _safeJsonParse(buffer) {
  try {
    return JSON.parse(buffer.toString());
  } catch (e) {
    return null;
  }
}

async function publishEvent(kafka, topic, event) {
  const logger = createLogger('publishEvent');
  const producer = kafka.producer({ createPartitioner: Partitioners.LegacyPartitioner });
  try {
    logger.debug('connecting producer', { topic });
    await producer.connect();
    const payload = { value: JSON.stringify(event) };
    logger.info('sending message', { topic, eventId: event.event_id });
    await producer.send({ topic, messages: [payload] });
    logger.debug('message sent', { topic });
  } catch (err) {
    logger.error('failed to publish event', err);
    throw err;
  } finally {
    try {
      await producer.disconnect();
      logger.debug('producer disconnected');
    } catch (e) {
      logger.warn('error disconnecting producer', { error: e && e.message });
    }
  }
}

async function collectMessages(kafka, topic, { groupId = `test-collector-${Date.now()}`, timeoutMs = 5000 } = {}) {
  const logger = createLogger('collectMessages');
  const consumer = kafka.consumer({ groupId });
  const messages = [];
  try {
    logger.debug('connecting consumer', { topic, groupId });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: false });

    await consumer.run({
      eachMessage: async ({ message }) => {
        const parsed = _safeJsonParse(message.value);
        if (parsed) {
          messages.push(parsed);
          logger.debug('collected message', { topic, valueSnippet: JSON.stringify(parsed).slice(0, 200) });
        }
      }
    });

    logger.info('collecting messages window', { topic, timeoutMs });
    await new Promise(r => setTimeout(r, timeoutMs));
    logger.info('collection window complete', { topic, collected: messages.length });
  } catch (err) {
    logger.error('error while collecting messages', err);
    throw err;
  } finally {
    try {
      await consumer.disconnect();
      logger.debug('consumer disconnected', { topic, groupId });
    } catch (e) {
      logger.warn('error disconnecting consumer', { error: e && e.message });
    }
  }

  return messages;
}

// (exports are declared at the end of the file to include all helpers)

/**
 * Collect messages that match a predicate and stop when expectedCount is reached or timeout.
 * predicate: (msg) => boolean
 */
async function collectMatchingMessages(kafka, topic, predicate, expectedCount = 1, { groupId = `tests-group-${Date.now()}`, timeoutMs = 8000 } = {}) {
  const logger = createLogger('collectMatchingMessages');
  const consumer = kafka.consumer({ groupId });
  const received = [];
  let finished = false;

  try {
    logger.debug('connecting consumer for matching', { topic, groupId, expectedCount });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: false });

    const runPromise = consumer.run({
      eachMessage: async ({ message }) => {
        if (finished) return;
        try {
          const msg = JSON.parse(message.value.toString());
          if (predicate(msg)) {
            received.push(msg);
            logger.debug('matched message', { topic, matchedCount: received.length });
            if (received.length >= expectedCount) {
              finished = true;
              try { await consumer.stop(); } catch (e) { /* ignore stop errors */ }
            }
          }
        } catch (e) {
          logger.warn('failed to parse message in matching collector', { error: e && e.message });
        }
      }
    });

    // wait for either completion or timeout
    await Promise.race([
      (async () => {
        while (!finished) {
          await new Promise(r => setTimeout(r, 100));
        }
      })(),
      new Promise(r => setTimeout(r, timeoutMs))
    ]);

    if (!finished) {
      logger.info('matching collector timed out before expected count', { topic, expectedCount, received: received.length });
      try { await consumer.stop(); } catch (e) { /* ignore */ }
    } else {
      logger.info('matching collector finished early', { topic, expectedCount, received: received.length });
    }

    await consumer.disconnect();
    await runPromise;
    return received;
  } catch (err) {
    logger.error('error in collectMatchingMessages', err);
    try { await consumer.disconnect(); } catch (e) { /* ignore */ }
    throw err;
  }
}

// Convenience wrappers
async function collectByEventId(kafka, topic, eventId, expectedCount = 1, options = {}) {
  const logger = createLogger('collectByEventId');
  logger.info('collectByEventId called', { topic, eventId, expectedCount });
  return collectMatchingMessages(kafka, topic, (m) => m.source_event_id === eventId || m.event_id === eventId, expectedCount, options);
}

async function collectByViolationType(kafka, topic, violationType, expectedCount = 1, options = {}) {
  const logger = createLogger('collectByViolationType');
  logger.info('collectByViolationType called', { topic, violationType, expectedCount });
  return collectMatchingMessages(kafka, topic, (m) => m.violation_type === violationType, expectedCount, options);
}

async function collectByAssetRemediation(kafka, topic, assetId, remediationType, expectedCount = 1, options = {}) {
  const logger = createLogger('collectByAssetRemediation');
  logger.info('collectByAssetRemediation called', { topic, assetId, remediationType, expectedCount });
  return collectMatchingMessages(
    kafka,
    topic,
    (m) => m.asset_id === assetId,
    expectedCount,
    options
  );
}

module.exports = {
  createKafka,
  publishEvent,
  collectMessages,
  collectMatchingMessages,
  collectByEventId,
  collectByViolationType,
  collectByAssetRemediation,
  createLogger,
};
