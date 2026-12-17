package com.study.consumer.dlt

import com.study.consumer.metrics.OrderMetrics
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.ProducerRecord
import org.junit.jupiter.api.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class DltReprocessorTest {

    private val registry = SimpleMeterRegistry()
    private val reader: DltReader = mock()
    private val template: KafkaTemplate<String, Any> = mock()
    private val reprocessor = DltReprocessor(reader, DltReprocessPolicy(2), template, OrderMetrics(registry), "orders")

    init {
        whenever(template.send(any<ProducerRecord<String, Any>>()))
            .thenReturn(CompletableFuture.completedFuture(mock<SendResult<String, Any>>()))
    }

    private val replayableError = mapOf(
        "kafka_dlt-exception-fqcn" to "org.springframework.kafka.listener.ListenerExecutionFailedException",
        "kafka_dlt-exception-cause-fqcn" to "org.springframework.dao.DataAccessResourceFailureException",
    )
    private val jsonError = mapOf("kafka_dlt-exception-fqcn" to "org.springframework.kafka.support.serializer.DeserializationException")

    private fun dltRecord(
        offset: Long = 0,
        key: String = "cli-1",
        value: String = """{"orderId":"x"}""",
        headers: Map<String, String> = replayableError,
    ) = ConsumerRecord("orders.DLT", 1, offset, key, value.toByteArray()).also { r ->
        headers.forEach { (k, v) -> r.headers().add(k, v.toByteArray()) }
    }

    /** O reader de mentira entrega as mensagens ao handler, como o de verdade faria. */
    private fun dltContains(vararg records: ConsumerRecord<String, ByteArray>) {
        whenever(reader.read(any())).thenAnswer { invocation ->
            val handler = invocation.getArgument<(ConsumerRecord<String, ByteArray>) -> Unit>(0)
            records.forEach(handler)
            records.size
        }
    }

    private fun headerText(record: ProducerRecord<*, *>, name: String) =
        record.headers().lastHeader(name)?.value()?.let { String(it) }

    @Test
    fun `reenvia para orders com a mesma chave e o mesmo valor em bytes`() {
        dltContains(dltRecord(key = "cli-9", value = """{"orderId":"abc"}"""))

        reprocessor.reprocess()

        val captor = argumentCaptor<ProducerRecord<String, Any>>()
        verify(template).send(captor.capture())
        val out = captor.firstValue
        assertEquals("orders", out.topic())
        assertEquals("cli-9", out.key())
        assertNull(out.partition(), "a partição fica por conta da chave")
        assertContentEquals("""{"orderId":"abc"}""".toByteArray(), out.value() as ByteArray)
    }

    @Test
    fun `primeiro reenvio grava reprocess-count 1 e remove os cabecalhos kafka_dlt`() {
        dltContains(dltRecord())

        reprocessor.reprocess()

        val captor = argumentCaptor<ProducerRecord<String, Any>>()
        verify(template).send(captor.capture())
        val out = captor.firstValue
        assertEquals("1", headerText(out, "reprocess-count"))
        assertTrue(out.headers().none { it.key().startsWith("kafka_dlt-") })
    }

    @Test
    fun `reenvio de quem ja foi reenviada soma 1 sem duplicar o cabecalho`() {
        dltContains(dltRecord(headers = replayableError + ("reprocess-count" to "1")))

        reprocessor.reprocess()

        val captor = argumentCaptor<ProducerRecord<String, Any>>()
        verify(template).send(captor.capture())
        val out = captor.firstValue
        assertEquals("2", headerText(out, "reprocess-count"))
        assertEquals(1, out.headers().count { it.key() == "reprocess-count" })
    }

    @Test
    fun `preserva cabecalhos da aplicacao que nao sao do Kafka DLT`() {
        dltContains(dltRecord(headers = replayableError + ("trace-id" to "t-1")))

        reprocessor.reprocess()

        val captor = argumentCaptor<ProducerRecord<String, Any>>()
        verify(template).send(captor.capture())
        assertEquals("t-1", headerText(captor.firstValue, "trace-id"))
    }

    @Test
    fun `JSON quebrado nao e reenviado`() {
        dltContains(dltRecord(value = "isto nao e json", headers = jsonError))

        val result = reprocessor.reprocess()

        verify(template, never()).send(any<ProducerRecord<String, Any>>())
        assertEquals(ReprocessResult(read = 1, resent = 0, skippedNotReplayable = 1, skippedLimitReached = 0), result)
    }

    @Test
    fun `mensagem no limite de reenvios nao e reenviada`() {
        dltContains(dltRecord(headers = replayableError + ("reprocess-count" to "2")))

        val result = reprocessor.reprocess()

        verify(template, never()).send(any<ProducerRecord<String, Any>>())
        assertEquals(ReprocessResult(read = 1, resent = 0, skippedNotReplayable = 0, skippedLimitReached = 1), result)
    }

    @Test
    fun `resultado conta cada tipo de decisao`() {
        dltContains(
            dltRecord(offset = 0),
            dltRecord(offset = 1, headers = jsonError),
            dltRecord(offset = 2, headers = replayableError + ("reprocess-count" to "2")),
            dltRecord(offset = 3),
        )

        val result = reprocessor.reprocess()

        assertEquals(ReprocessResult(read = 4, resent = 2, skippedNotReplayable = 1, skippedLimitReached = 1), result)
        verify(template, times(2)).send(any<ProducerRecord<String, Any>>())
    }

    @Test
    fun `DLT vazia devolve tudo zerado`() {
        dltContains()

        assertEquals(ReprocessResult(0, 0, 0, 0), reprocessor.reprocess())
    }

    @Test
    fun `falha no envio sobe a excecao para o leitor nao confirmar a mensagem`() {
        dltContains(dltRecord())
        whenever(template.send(any<ProducerRecord<String, Any>>()))
            .thenReturn(CompletableFuture.failedFuture(IllegalStateException("broker fora")))

        assertFailsWith<ExecutionException> { reprocessor.reprocess() }
    }

    @Test
    fun `contadores por resultado acompanham a decisao de cada mensagem`() {
        dltContains(
            dltRecord(offset = 0),
            dltRecord(offset = 1, headers = jsonError),
            dltRecord(offset = 2, headers = replayableError + ("reprocess-count" to "2")),
            dltRecord(offset = 3),
        )

        reprocessor.reprocess()

        fun n(result: String) = registry.counter(OrderMetrics.DLT_REPROCESSED, "result", result).count()
        assertEquals(2.0, n("resent"))
        assertEquals(1.0, n("not_replayable"))
        assertEquals(1.0, n("limit_reached"))
    }
}
