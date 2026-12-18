package com.study.producer.metrics

import io.micrometer.core.instrument.MeterRegistry
import org.springframework.stereotype.Component

/** Contadores do producer, publicados no Micrometer (aparecem em /actuator/metrics). */
@Component
class OrderMetrics(private val registry: MeterRegistry) {

    /** O broker confirmou a gravação do pedido no tópico. */
    fun published() = registry.counter(ORDERS_PUBLISHED).increment()

    /** O envio falhou: na hora (Kafka fora do ar) ou depois (broker recusou). */
    fun publishFailed() = registry.counter(ORDERS_PUBLISH_FAILED).increment()

    companion object {
        const val ORDERS_PUBLISHED = "orders.published"
        const val ORDERS_PUBLISH_FAILED = "orders.publish.failed"
    }
}
