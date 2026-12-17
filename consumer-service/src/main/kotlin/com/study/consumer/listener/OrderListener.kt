package com.study.consumer.listener

import com.study.consumer.entity.OrderEntity
import com.study.consumer.metrics.OrderMetrics
import com.study.consumer.model.OrderEvent
import com.study.consumer.repository.OrderRepository
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component
import java.time.Clock
import java.time.Instant

@Component
class OrderListener(
    private val repository: OrderRepository,
    private val clock: Clock,
    private val metrics: OrderMetrics,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    /**
     * O Spring chama este método para cada mensagem do tópico. O ConsumerRecord traz,
     * além do valor já convertido em OrderEvent, a partição e o offset de origem.
     */
    @KafkaListener(topics = ["\${app.kafka.topic}"])
    fun consume(record: ConsumerRecord<String, OrderEvent>) {
        val event: OrderEvent = record.value()
        val entity = OrderEntity(
            orderId = event.orderId,
            customerId = event.customerId,
            amount = event.amount,
            createdAt = event.createdAt,
            kafkaPartition = record.partition(),
            kafkaOffset = record.offset(),
            processedAt = Instant.now(clock),
        )
        if (repository.insertIfAbsent(entity) == 0) {
            // Kafka entrega "pelo menos uma vez": o mesmo pedido pode chegar de novo. Ignoramos.
            log.warn(
                "Duplicado ignorado orderId={} partition={} offset={}",
                entity.orderId, record.partition(), record.offset(),
            )
            metrics.duplicateIgnored()
            return
        }
        metrics.orderSaved()
        log.info(
            "Gravado orderId={} key={} partition={} offset={}",
            entity.orderId, record.key(), record.partition(), record.offset(),
        )
    }
}
