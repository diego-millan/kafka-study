package com.study.consumer.model

import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

/**
 * Contrato com o producer-api: mesmo JSON que ele publica no tópico `orders`.
 * É uma cópia propositalmente separada, cada serviço tem o seu modelo.
 */
data class OrderEvent(
    val orderId: UUID,
    val customerId: String,
    val amount: BigDecimal,
    val createdAt: Instant,
)
