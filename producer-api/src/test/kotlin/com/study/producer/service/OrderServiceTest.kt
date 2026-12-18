package com.study.producer.service

import com.study.producer.metrics.OrderMetrics
import com.study.producer.model.OrderEvent
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.eq
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertSame

class OrderServiceTest {

    private val template: KafkaTemplate<String, OrderEvent> = mock()
    private val registry = SimpleMeterRegistry()
    private val service = OrderService(template, OrderMetrics(registry), "orders")

    private val event = OrderEvent(UUID.randomUUID(), "cli-1", BigDecimal("99.90"), Instant.now())

    private fun sendResult(): SendResult<String, OrderEvent> {
        val meta = RecordMetadata(TopicPartition("orders", 2), 0L, 0, 0L, 0, 0)
        return SendResult(ProducerRecord("orders", event.customerId, event), meta)
    }

    @Test
    fun `publica no topico configurado usando customerId como key`() {
        whenever(template.send(any<String>(), any<String>(), any<OrderEvent>()))
            .thenReturn(CompletableFuture.completedFuture(sendResult()))

        service.publish(event).get()

        verify(template).send(eq("orders"), eq("cli-1"), eq(event))
    }

    @Test
    fun `devolve o resultado do envio com a particao`() {
        val result = sendResult()
        whenever(template.send(any<String>(), any<String>(), any<OrderEvent>()))
            .thenReturn(CompletableFuture.completedFuture(result))

        val returned = service.publish(event).get()

        assertSame(result, returned)
        assertEquals(2, returned.recordMetadata.partition())
    }

    @Test
    fun `falha do broker chega ao future sem lancar na chamada`() {
        whenever(template.send(any<String>(), any<String>(), any<OrderEvent>()))
            .thenReturn(CompletableFuture.failedFuture(RuntimeException("broker fora do ar")))

        val future = service.publish(event) // não deve lançar aqui

        val ex = assertFailsWith<ExecutionException> { future.get() }
        assertEquals("broker fora do ar", ex.cause?.message)
    }

    @Test
    fun `usa o nome do topico recebido na configuracao`() {
        val custom = OrderService(template, OrderMetrics(registry), "pedidos-teste")
        whenever(template.send(any<String>(), any<String>(), any<OrderEvent>()))
            .thenReturn(CompletableFuture.completedFuture(sendResult()))

        custom.publish(event).get()

        verify(template).send(eq("pedidos-teste"), eq("cli-1"), eq(event))
    }

    @Test
    fun `clientes diferentes usam keys diferentes`() {
        whenever(template.send(any<String>(), any<String>(), any<OrderEvent>()))
            .thenReturn(CompletableFuture.completedFuture(sendResult()))
        val other = event.copy(orderId = UUID.randomUUID(), customerId = "cli-2")

        service.publish(event).get()
        service.publish(other).get()

        verify(template).send(eq("orders"), eq("cli-1"), eq(event))
        verify(template).send(eq("orders"), eq("cli-2"), eq(other))
    }

    private fun count(name: String) = registry.counter(name).count()

    @Test
    fun `envio confirmado incrementa orders published`() {
        whenever(template.send(any<String>(), any<String>(), any<OrderEvent>()))
            .thenReturn(CompletableFuture.completedFuture(sendResult()))

        service.publish(event).get()

        assertEquals(1.0, count(OrderMetrics.ORDERS_PUBLISHED))
        assertEquals(0.0, count(OrderMetrics.ORDERS_PUBLISH_FAILED))
    }

    @Test
    fun `falha do broker depois do envio incrementa orders publish failed`() {
        whenever(template.send(any<String>(), any<String>(), any<OrderEvent>()))
            .thenReturn(CompletableFuture.failedFuture(RuntimeException("broker recusou")))

        service.publish(event)

        assertEquals(1.0, count(OrderMetrics.ORDERS_PUBLISH_FAILED))
        assertEquals(0.0, count(OrderMetrics.ORDERS_PUBLISHED))
    }

    @Test
    fun `falha imediata do send conta como falha e sobe a excecao`() {
        whenever(template.send(any<String>(), any<String>(), any<OrderEvent>()))
            .thenThrow(org.springframework.kafka.KafkaException("Send failed"))

        assertFailsWith<org.springframework.kafka.KafkaException> { service.publish(event) }

        assertEquals(1.0, count(OrderMetrics.ORDERS_PUBLISH_FAILED))
        assertEquals(0.0, count(OrderMetrics.ORDERS_PUBLISHED))
    }
}
