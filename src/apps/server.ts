import Fastify from 'fastify'
import Value from 'typebox/value'
import { TelemetrySchema, type TelemetryDTO } from '../schemas/telemetry.schema.js'
import { Redis } from 'ioredis'
import { redis } from '../config/redis.js'

const app = Fastify({
  logger: false,
})

app.post('/api/v1/telemetry', {
  schema: {
    body: TelemetrySchema
  }
}, async (request, reply) => {
  const body = request.body as TelemetryDTO

  const streamId = await redis.xadd("stream:telemetry:engine", "MAXLEN", "~", "100000", "*", "service_id", body.service_id, "metric_name", body.metric_name, "value", body.value.toString(), "status", body.status.toString(), "timestamp", body.timestamp.toString())

  return reply.status(202).send({
    status: "accepted",
    streamId
  })
})

const start = async () => {
  try {
    await app.listen({ port: 3000, host: '0.0.0.0' })
  } catch (err) {
    app.log.error(err)
    process.exit(1)
  }
}

start()
