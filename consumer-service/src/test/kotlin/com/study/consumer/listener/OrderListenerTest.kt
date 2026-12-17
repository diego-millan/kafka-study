package com.study.consumer.listener

import com.study.consumer.entity.OrderEntity
import com.study.consumer.metrics.OrderMetrics
import com.study.consumer.model.OrderEvent
import com.study.consumer.repository.OrderRepository
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.junit.jupiter.api.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.never
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import java.math.BigDecimal
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID
import kotlin.test.assertEquals

class OrderListenerTest {

    private val repository: OrderRepository = mock()
    private val now = Instant.parse("2026-12-16T12:00:00Z")
    private val registry = SimpleMeterRegistry()
    private val listener = OrderListener(repository, Clock.fixed(now, ZoneOffset.UTC), OrderMetrics(registry))

    init {
        whenever(repository.insertIfAbsent(any())).thenReturn(1)
    }

    private val event = OrderEvent(
        orderId = UUID.randomUUID(),
        customerId = "cli-1",
        amount = BigDecimal("99.90"),
        createdAt = Instant.parse("2026-12-16T11:59:00Z"),
    )

    private fun saved(): OrderEntity {
        val captor = argumentCaptor<OrderEntity>()
        verify(repository).insertIfAbsent(captor.capture())
        return captor.firstValue
    }

    @Test
    fun `grava no banco os dados do evento`() {
        listener.consume(ConsumerRecord("orders", 2, 7L, "cli-1", event))

        val entity = saved()
        assertEquals(event.orderId, entity.orderId)
        assertEquals("cli-1", entity.customerId)
        assertEquals(BigDecimal("99.90"), entity.amount)
        assertEquals(event.createdAt, entity.createdAt)
    }

    @Test
    fun `guarda a particao e o offset de origem da mensagem`() {
        listener.consume(ConsumerRecord("orders", 2, 7L, "cli-1", event))

        val entity = saved()
        assertEquals(2, entity.kafkaPartition)
        assertEquals(7L, entity.kafkaOffset)
    }

    @Test
    fun `processedAt vem do relogio injetado`() {
        listener.consume(ConsumerRecord("orders", 0, 0L, "cli-1", event))

        assertEquals(now, saved().processedAt)
    }

    @Test
    fun `erro do banco sobe para o Spring Kafka tratar`() {
        whenever(repository.insertIfAbsent(any())).thenThrow(IllegalStateException("banco fora"))

        val ex = kotlin.test.assertFailsWith<IllegalStateException> {
            listener.consume(ConsumerRecord("orders", 0, 0L, "cli-1", event))
        }
        assertEquals("banco fora", ex.message)
    }

    @Test
    fun `pedido duplicado e ignorado sem erro`() {
        whenever(repository.insertIfAbsent(any())).thenReturn(0)

        // não lança exceção: o offset é confirmado e a mensagem repetida some em silêncio
        listener.consume(ConsumerRecord("orders", 0, 5L, "cli-1", event))

        verify(repository).insertIfAbsent(any())
        verify(repository, never()).save(any<OrderEntity>())
    }

    @Test
    fun `nunca usa save, que sobrescreveria um duplicado`() {
        listener.consume(ConsumerRecord("orders", 0, 0L, "cli-1", event))

        verify(repository, never()).save(any<OrderEntity>())
    }

    private fun count(name: String) = registry.counter(name).count()

    @Test
    fun `pedido novo incrementa orders saved`() {
        listener.consume(ConsumerRecord("orders", 0, 0L, "cli-1", event))

        assertEquals(1.0, count(OrderMetrics.ORDERS_SAVED))
        assertEquals(0.0, count(OrderMetrics.ORDERS_DUPLICATES))
    }

    @Test
    fun `duplicado incrementa orders duplicates e nao orders saved`() {
        whenever(repository.insertIfAbsent(any())).thenReturn(0)

        listener.consume(ConsumerRecord("orders", 0, 5L, "cli-1", event))

        assertEquals(1.0, count(OrderMetrics.ORDERS_DUPLICATES))
        assertEquals(0.0, count(OrderMetrics.ORDERS_SAVED))
    }

    @Test
    fun `erro do banco nao conta como gravado nem como duplicado`() {
        whenever(repository.insertIfAbsent(any())).thenThrow(IllegalStateException("banco fora"))

        kotlin.runCatching { listener.consume(ConsumerRecord("orders", 0, 0L, "cli-1", event)) }

        assertEquals(0.0, count(OrderMetrics.ORDERS_SAVED))
        assertEquals(0.0, count(OrderMetrics.ORDERS_DUPLICATES))
    }
}
