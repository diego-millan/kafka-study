package com.study.consumer.entity

import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals

class OrderEntityTest {

    private fun order(id: UUID, customer: String = "cli-1", offset: Long = 0) = OrderEntity(
        orderId = id, customerId = customer, amount = BigDecimal("10.00"),
        createdAt = Instant.now(), kafkaPartition = 0, kafkaOffset = offset, processedAt = Instant.now(),
    )

    @Test
    fun `mesmo orderId e igual mesmo com outros campos diferentes`() {
        val id = UUID.randomUUID()
        assertEquals(order(id, "cli-1", 1), order(id, "cli-2", 99))
        assertEquals(order(id).hashCode(), order(id, "cli-2").hashCode())
    }

    @Test
    fun `orderId diferente nao e igual`() {
        assertNotEquals(order(UUID.randomUUID()), order(UUID.randomUUID()))
    }

    @Test
    fun `nao e igual a outro tipo nem a nulo`() {
        val o = order(UUID.randomUUID())
        assertNotEquals<Any?>(o, "texto")
        assertNotEquals<Any?>(o, null)
    }

    @Test
    fun `toString mostra os campos principais`() {
        val id = UUID.randomUUID()
        val text = order(id, "cli-9", 5).toString()
        assert(text.contains(id.toString()) && text.contains("cli-9") && text.contains("offset=5"))
    }
}
