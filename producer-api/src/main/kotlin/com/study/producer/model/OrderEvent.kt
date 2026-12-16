package com.study.producer.model

import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

/** O que vai para o tópico Kafka `orders` (serializado em JSON). */
data class OrderEvent(
    val orderId: UUID,
    val customerId: String,
    val amount: BigDecimal,
    val createdAt: Instant,
) {
    companion object {
        fun from(request: OrderRequest) = OrderEvent(
            orderId = UUID.randomUUID(),
            customerId = request.customerId,
            amount = request.amount,
            createdAt = Instant.now(),
        )
    }
}
