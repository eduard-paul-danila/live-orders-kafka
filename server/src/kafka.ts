import confluent from '@confluentinc/kafka-javascript';
import type { KafkaJS } from '@confluentinc/kafka-javascript';
import { config } from './config.js';
import { PARTITIONS, TOPICS } from './pipeline.js';

const { Kafka, logLevel } = confluent.KafkaJS;

export function createKafka(clientId: string): KafkaJS.Kafka {
  return new Kafka({
    kafkaJS: { clientId, brokers: config.kafkaBrokers, logLevel: logLevel.ERROR },
  });
}

export function createProducer(kafka: KafkaJS.Kafka): KafkaJS.Producer {
  // Fail a send after 5 s instead of the default minutes: the outbox retries anyway.
  return kafka.producer({ kafkaJS: { acks: -1 }, 'message.timeout.ms': 5000 });
}

export function createConsumer(kafka: KafkaJS.Kafka, groupId: string): KafkaJS.Consumer {
  return kafka.consumer({
    kafkaJS: {
      groupId,
      fromBeginning: true,
      autoCommit: true,
      // Offsets are committed after the handler, so a crash means redelivery, never loss.
      autoCommitInterval: 1000,
      sessionTimeout: 10_000,
    },
    // Static membership: a restarted service takes its partitions back at once,
    // instead of waiting for the crashed member's session to time out.
    'group.instance.id': `${groupId}-1`,
  });
}

export async function ensureTopics(kafka: KafkaJS.Kafka): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const existing = new Set(await admin.listTopics());
    const topics = TOPICS.filter((topic) => !existing.has(topic)).map((topic) => ({
      topic,
      numPartitions: PARTITIONS,
      replicationFactor: 1,
    }));
    if (topics.length > 0) await admin.createTopics({ topics });
  } finally {
    await admin.disconnect();
  }
}
