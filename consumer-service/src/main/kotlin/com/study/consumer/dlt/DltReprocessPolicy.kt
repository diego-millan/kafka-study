package com.study.consumer.dlt

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component

/** O que fazer com uma mensagem que está na `orders.DLT`. */
enum class DltDecision {
    /** A causa era temporária: vale reenviar para `orders`. */
    RESEND,

    /** JSON quebrado ou dado inválido: reenviar falharia de novo, precisa de correção manual. */
    SKIP_NOT_REPLAYABLE,

    /** Já foi reenviada o máximo de vezes e voltou para a DLT: para não virar um loop. */
    SKIP_LIMIT_REACHED,
}

/**
 * Regra de decisão, sem tocar no Kafka (por isso é fácil de testar).
 * Olha os cabeçalhos que o Spring Kafka grava na DLT (`kafka_dlt-exception-*`)
 * e o `reprocess-count`, que nós mesmos incrementamos a cada reenvio (5b).
 */
@Component
class DltReprocessPolicy(
    @Value("\${app.kafka.dlt.max-reprocess}") private val maxReprocess: Int,
) {
    companion object {
        const val REPROCESS_COUNT_HEADER = "reprocess-count"
        private const val EXCEPTION_FQCN_HEADER = "kafka_dlt-exception-fqcn"
        private const val EXCEPTION_CAUSE_FQCN_HEADER = "kafka_dlt-exception-cause-fqcn"

        /** Os mesmos erros que o handler já trata como "sem retry" (camada 4b). */
        private val NOT_REPLAYABLE = setOf(
            "org.springframework.kafka.support.serializer.DeserializationException",
            "org.springframework.dao.DataIntegrityViolationException",
        )
    }

    fun decide(record: ConsumerRecord<*, *>): DltDecision = when {
        // a exceção do listener vem embrulhada: conferimos a exceção e a causa
        errorClasses(record).any { it in NOT_REPLAYABLE } -> DltDecision.SKIP_NOT_REPLAYABLE
        reprocessCount(record) >= maxReprocess -> DltDecision.SKIP_LIMIT_REACHED
        else -> DltDecision.RESEND
    }

    /** Quantas vezes esta mensagem já foi reenviada (0 se nunca). */
    fun reprocessCount(record: ConsumerRecord<*, *>): Int =
        headerText(record, REPROCESS_COUNT_HEADER)?.toIntOrNull() ?: 0

    private fun errorClasses(record: ConsumerRecord<*, *>): List<String> =
        listOfNotNull(
            headerText(record, EXCEPTION_FQCN_HEADER),
            headerText(record, EXCEPTION_CAUSE_FQCN_HEADER),
        )

    private fun headerText(record: ConsumerRecord<*, *>, name: String): String? =
        record.headers().lastHeader(name)?.value()?.let { String(it) }
}
