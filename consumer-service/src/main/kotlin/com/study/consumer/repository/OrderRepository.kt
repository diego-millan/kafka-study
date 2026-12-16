package com.study.consumer.repository

import com.study.consumer.entity.OrderEntity
import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.data.repository.query.Param
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

/** O Spring gera a implementação: save, findById, existsById, count... */
interface OrderRepository : JpaRepository<OrderEntity, UUID> {
    fun findByCustomerId(customerId: String): List<OrderEntity>

    /**
     * Grava o pedido só se o orderId ainda não existir (idempotência).
     * O banco decide de forma atômica: se a PK já existe, não faz nada.
     * Retorna 1 se gravou e 0 se era duplicado.
     * (save() não serve: com id já preenchido ele faria UPDATE e sobrescreveria a linha.)
     */
    @Transactional
    @Modifying
    @Query(
        nativeQuery = true,
        value = """
            INSERT INTO orders (order_id, customer_id, amount, created_at, kafka_partition, kafka_offset, processed_at)
            VALUES (:#{#e.orderId}, :#{#e.customerId}, :#{#e.amount}, :#{#e.createdAt},
                    :#{#e.kafkaPartition}, :#{#e.kafkaOffset}, :#{#e.processedAt})
            ON CONFLICT (order_id) DO NOTHING
        """,
    )
    fun insertIfAbsent(@Param("e") entity: OrderEntity): Int
}
