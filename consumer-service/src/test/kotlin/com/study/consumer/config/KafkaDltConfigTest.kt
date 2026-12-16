package com.study.consumer.config

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.ProducerRecord
import org.junit.jupiter.api.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import java.nio.ByteBuffer
import java.util.concurrent.CompletableFuture
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class KafkaDltConfigTest {

    private val config = KafkaDltConfig("orders", "localhost:9092")

    @Test
    fun `descreve o topico orders DLT com 3 particoes e 1 replica`() {
        val topic = config.dltTopic()

        assertEquals("orders.DLT", topic.name())
        assertEquals(3, topic.numPartitions())
        assertEquals(1, topic.replicationFactor().toInt())
    }

    @Test
    fun `o nome da DLT segue o topico configurado`() {
        assertEquals("pedidos.DLT", KafkaDltConfig("pedidos", "x:9092").dltTopic().name())
    }

    @Test
    fun `recoverer publica em orders DLT na mesma particao e com o motivo do erro nos cabecalhos`() {
        val template: KafkaTemplate<String, Any> = mock()
        whenever(template.send(any<ProducerRecord<String, Any>>()))
            .thenReturn(CompletableFuture.completedFuture(mock<SendResult<String, Any>>()))
        val recoverer = config.deadLetterRecoverer(template)

        recoverer.accept(
            ConsumerRecord("orders", 2, 15L, "cli-1", "valor" as Any),
            IllegalStateException("banco fora"),
        )

        val captor = argumentCaptor<ProducerRecord<String, Any>>()
        verify(template).send(captor.capture())
        val sent = captor.firstValue
        assertEquals("orders.DLT", sent.topic())
        assertEquals(2, sent.partition())
        assertEquals("cli-1", sent.key())
        val headers = sent.headers().associate { it.key() to it.value() }
        fun text(name: String) = String(headers.getValue(name))
        assertTrue(text("kafka_dlt-exception-message").contains("banco fora"))
        assertTrue(text("kafka_dlt-exception-fqcn").endsWith("IllegalStateException"))
        assertEquals("orders", text("kafka_dlt-original-topic"))
        // partição e offset de origem vão como números binários (int e long)
        assertEquals(2, ByteBuffer.wrap(headers.getValue("kafka_dlt-original-partition")).int)
        assertEquals(15L, ByteBuffer.wrap(headers.getValue("kafka_dlt-original-offset")).long)
    }
}
