package com.study.consumer.metrics

import io.micrometer.core.instrument.MeterRegistry
import org.springframework.stereotype.Component

/**
 * Contadores do consumer, publicados no Micrometer (aparecem em /actuator/metrics).
 * Um contador só sobe: o valor é "quantas vezes aconteceu desde que o app subiu".
 * Centralizar aqui evita nomes de métrica espalhados pelo código.
 */
@Component
class OrderMetrics(private val registry: MeterRegistry) {

    /** Pedido novo gravado no banco. */
    fun orderSaved() = registry.counter(ORDERS_SAVED).increment()

    /** Pedido repetido, ignorado pela idempotência. */
    fun duplicateIgnored() = registry.counter(ORDERS_DUPLICATES).increment()

    /** Mensagem publicada na orders.DLT (retries esgotados ou erro sem retry). */
    fun sentToDlt() = registry.counter(DLT_PUBLISHED).increment()

    /** Resultado de uma mensagem no reprocessamento da DLT: resent, not_replayable ou limit_reached. */
    fun dltReprocessed(result: String) = registry.counter(DLT_REPROCESSED, "result", result).increment()

    companion object {
        const val ORDERS_SAVED = "orders.saved"
        const val ORDERS_DUPLICATES = "orders.duplicates"
        const val DLT_PUBLISHED = "orders.dlt.published"
        const val DLT_REPROCESSED = "orders.dlt.reprocessed"
    }
}
