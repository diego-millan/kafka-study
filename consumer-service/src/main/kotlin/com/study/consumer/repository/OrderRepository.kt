package com.study.consumer.repository

import com.study.consumer.entity.OrderEntity
import org.springframework.data.jpa.repository.JpaRepository
import java.util.UUID

/** O Spring gera a implementação: save, findById, existsById, count... */
interface OrderRepository : JpaRepository<OrderEntity, UUID> {
    fun findByCustomerId(customerId: String): List<OrderEntity>
}
