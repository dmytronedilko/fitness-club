import { Kafka, logLevel } from 'kafkajs';
import { env } from './db.mjs';
export const kafka = new Kafka({
  clientId:env.INSTANCE??'fitness-club',
  brokers:[env.KAFKA_BROKER??'localhost:9092'],logLevel:logLevel.WARN,
  retry:{retries:8},
});
export const topics=['domain-events','domain-events.dlq','notifications','entries'];
