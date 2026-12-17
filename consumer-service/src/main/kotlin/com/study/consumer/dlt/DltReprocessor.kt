package com.study.consumer.dlt

import com.study.consumer.metrics.OrderMetrics
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.ProducerRecord
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.kafka.core.KafkaOperations
import org.springframework.stereotype.Service
import java.util.concurrent.TimeUnit

/** Resumo de uma execução: quantas mensagens da DLT foram lidas e o que se fez com cada uma. */
data class ReprocessResult(
    val read: Int,
    val resent: Int,
    val skippedNotReplayable: Int,
    val skippedLimitReached: Int,
)

/**
 * Lê a `orders.DLT`, decide por mensagem (DltReprocessPolicy) e reenvia as válidas para `orders`.
 *
 * - O valor vai como bytes originais e a chave é a mesma, então o listener processa como se fosse nova
 *   (e, com a mesma chave, cai na mesma partição de antes).
 * - O cabeçalho `reprocess-count` sobe 1 a cada reenvio. Se a mensagem falhar de novo e voltar à DLT, ele
 *   viaja junto e a regra para no limite.
 * - Os cabeçalhos `kafka_dlt-*` antigos não são copiados: a próxima falha grava os dela.
 * - Se o envio falhar, a exceção sobe e o leitor NÃO confirma essa mensagem: ela continua pendente.
 * - Reenviar duas vezes é seguro: o consumer é idempotente (camada 4a).
 */
@Service
class DltReprocessor(
    private val reader: DltReader,
    private val policy: DltReprocessPolicy,
    private val template: KafkaOperations<String, Any>,
    private val metrics: OrderMetrics,
    @Value("\${app.kafka.topic}") private val topic: String,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    fun reprocess(): ReprocessResult {
        var resent = 0
        var notReplayable = 0
        var limitReached = 0

        val read = reader.read { record ->
            when (policy.decide(record)) {
                DltDecision.RESEND -> {
                    resend(record)
                    resent++
                    metrics.dltReprocessed("resent")
                }
                DltDecision.SKIP_NOT_REPLAYABLE -> {
                    log.warn("evento=dlt_ignorada motivo=nao_reenviavel partition={} offset={}", record.partition(), record.offset())
                    notReplayable++
                    metrics.dltReprocessed("not_replayable")
                }
                DltDecision.SKIP_LIMIT_REACHED -> {
                    log.warn("evento=dlt_ignorada motivo=limite_reenvios partition={} offset={}", record.partition(), record.offset())
                    limitReached++
                    metrics.dltReprocessed("limit_reached")
                }
            }
        }
        log.info("evento=dlt_resumo lidas={} reenviadas={} naoReenviaveis={} limite={}", read, resent, notReplayable, limitReached)
        return ReprocessResult(read, resent, notReplayable, limitReached)
    }

    private fun resend(record: ConsumerRecord<String, ByteArray>) {
        val out = ProducerRecord<String, Any>(topic, record.key(), record.value())
        record.headers()
            .filterNot { it.key().startsWith("kafka_dlt-") || it.key() == DltReprocessPolicy.REPROCESS_COUNT_HEADER }
            .forEach { out.headers().add(it) }
        out.headers().add(DltReprocessPolicy.REPROCESS_COUNT_HEADER, (policy.reprocessCount(record) + 1).toString().toByteArray())
        // get(): espera a confirmação do broker; se falhar, lança e o offset desta mensagem não é confirmado
        template.send(out).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS)
        log.info("evento=dlt_reenviada partition={} offset={} key={}", record.partition(), record.offset(), record.key())
    }

    private companion object {
        const val SEND_TIMEOUT_SECONDS = 10L
    }
}
