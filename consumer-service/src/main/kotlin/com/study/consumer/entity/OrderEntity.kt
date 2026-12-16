package com.study.consumer.entity

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID

/** Uma linha da tabela `orders`. A identidade é o orderId, não os demais campos. */
@Entity
@Table(name = "orders")
class OrderEntity(
    @Id
    @Column(name = "order_id")
    val orderId: UUID,

    @Column(name = "customer_id", nullable = false, length = 50)
    val customerId: String,

    @Column(name = "amount", nullable = false, precision = 12, scale = 2)
    val amount: BigDecimal,

    @Column(name = "created_at", nullable = false)
    val createdAt: Instant,

    @Column(name = "kafka_partition", nullable = false)
    val kafkaPartition: Int,

    @Column(name = "kafka_offset", nullable = false)
    val kafkaOffset: Long,

    @Column(name = "processed_at", nullable = false)
    val processedAt: Instant,
) {
    override fun equals(other: Any?): Boolean =
        this === other || (other is OrderEntity && orderId == other.orderId)

    override fun hashCode(): Int = orderId.hashCode()

    override fun toString(): String =
        "OrderEntity(orderId=$orderId, customerId=$customerId, amount=$amount, partition=$kafkaPartition, offset=$kafkaOffset)"
}
