package com.study.consumer.dlt

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

class DltReprocessPolicyTest {

    private val policy = DltReprocessPolicy(maxReprocess = 2)

    private fun record(
        fqcn: String? = "org.springframework.kafka.listener.ListenerExecutionFailedException",
        cause: String? = "org.springframework.dao.DataAccessResourceFailureException",
        count: String? = null,
    ): ConsumerRecord<String, ByteArray> {
        val record = ConsumerRecord("orders.DLT", 1, 0L, "k", "v".toByteArray())
        fqcn?.let { record.headers().add("kafka_dlt-exception-fqcn", it.toByteArray()) }
        cause?.let { record.headers().add("kafka_dlt-exception-cause-fqcn", it.toByteArray()) }
        count?.let { record.headers().add(DltReprocessPolicy.REPROCESS_COUNT_HEADER, it.toByteArray()) }
        return record
    }

    @Test
    fun `banco fora do ar e reenviado`() {
        assertEquals(DltDecision.RESEND, policy.decide(record()))
    }

    @Test
    fun `JSON quebrado nao e reenviado`() {
        val rec = record(fqcn = "org.springframework.kafka.support.serializer.DeserializationException", cause = null)

        assertEquals(DltDecision.SKIP_NOT_REPLAYABLE, policy.decide(rec))
    }

    @Test
    fun `violacao de integridade na causa nao e reenviada`() {
        val rec = record(cause = "org.springframework.dao.DataIntegrityViolationException")

        assertEquals(DltDecision.SKIP_NOT_REPLAYABLE, policy.decide(rec))
    }

    @Test
    fun `sem cabecalho de erro conta como nunca reenviada e e reenviada`() {
        assertEquals(DltDecision.RESEND, policy.decide(record(fqcn = null, cause = null)))
    }

    @Test
    fun `reenvia enquanto a contagem esta abaixo do limite`() {
        assertEquals(DltDecision.RESEND, policy.decide(record(count = "0")))
        assertEquals(DltDecision.RESEND, policy.decide(record(count = "1")))
    }

    @Test
    fun `no limite nao reenvia mais para evitar loop`() {
        assertEquals(DltDecision.SKIP_LIMIT_REACHED, policy.decide(record(count = "2")))
        assertEquals(DltDecision.SKIP_LIMIT_REACHED, policy.decide(record(count = "5")))
    }

    @Test
    fun `contagem ausente ou invalida vale zero`() {
        assertEquals(0, policy.reprocessCount(record(count = null)))
        assertEquals(0, policy.reprocessCount(record(count = "abc")))
        assertEquals(3, policy.reprocessCount(record(count = "3")))
    }

    @Test
    fun `erro sem retry tem prioridade sobre a contagem`() {
        val rec = record(fqcn = "org.springframework.kafka.support.serializer.DeserializationException", count = "2")

        assertEquals(DltDecision.SKIP_NOT_REPLAYABLE, policy.decide(rec))
    }

    @Test
    fun `o limite vem da configuracao`() {
        assertEquals(DltDecision.RESEND, DltReprocessPolicy(5).decide(record(count = "4")))
        assertEquals(DltDecision.SKIP_LIMIT_REACHED, DltReprocessPolicy(0).decide(record()))
    }
}
