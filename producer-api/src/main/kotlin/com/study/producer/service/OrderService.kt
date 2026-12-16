package com.study.producer.service

import com.study.producer.model.OrderEvent
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import org.springframework.stereotype.Service
import java.util.concurrent.CompletableFuture

@Service
class OrderService(
    private val kafkaTemplate: KafkaTemplate<String, OrderEvent>,
    @Value("\${app.kafka.topic}") private val topic: String,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    /**
     * Publica o evento no tópico usando customerId como key:
     * pedidos do mesmo cliente caem sempre na mesma partição.
     * O envio é assíncrono: o resultado chega depois, no whenComplete.
     */
    fun publish(event: OrderEvent): CompletableFuture<SendResult<String, OrderEvent>> =
        kafkaTemplate.send(topic, event.customerId, event)
            .whenComplete { result, error ->
                if (error != null) {
                    log.error("Falha ao publicar orderId={} no tópico {}", event.orderId, topic, error)
                } else {
                    val meta = result.recordMetadata
                    log.info(
                        "Publicado orderId={} key={} topic={} partition={} offset={}",
                        event.orderId, event.customerId, meta.topic(), meta.partition(), meta.offset(),
                    )
                }
            }
}
