package com.study.consumer.config

import com.study.consumer.metrics.OrderMetrics
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.kafka.listener.ConsumerRecordRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.util.backoff.ExponentialBackOff

/**
 * O que fazer quando o listener lança exceção (ex.: banco fora do ar).
 * O Spring Boot detecta um bean CommonErrorHandler e o usa no container do @KafkaListener.
 *
 * Com a espera padrão: tenta de novo após 1s, 2s e 4s (3 retries). Se continuar falhando (ou se o erro
 * for "sem retry"), o recoverer publica a mensagem em orders.DLT e o consumer segue em frente.
 */
@Configuration
class KafkaErrorHandlingConfig(
    @Value("\${app.kafka.retry.max-retries}") private val maxRetries: Int,
    @Value("\${app.kafka.retry.initial-interval-ms}") private val initialIntervalMs: Long,
    @Value("\${app.kafka.retry.multiplier}") private val multiplier: Double,
    private val metrics: OrderMetrics,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Bean
    fun kafkaErrorHandler(recoverer: ConsumerRecordRecoverer): DefaultErrorHandler {
        val backOff = ExponentialBackOff(initialIntervalMs, multiplier).apply {
            // maxAttempts = quantas vezes o ExponentialBackOff entrega um intervalo = quantos retries
            setMaxAttempts(maxRetries.toLong())
        }
        // Conta só depois que a publicação na DLT deu certo (se falhar, a exceção sobe e não conta).
        val countingRecoverer = ConsumerRecordRecoverer { record, ex ->
            recoverer.accept(record, ex)
            metrics.sentToDlt()
            // ERROR: a mensagem saiu do fluxo normal e alguém precisa olhar a DLT.
            log.error(
                "evento=enviado_dlt partition={} offset={} erro={} causa={}",
                record.partition(), record.offset(), ex.javaClass.simpleName, ex.cause?.javaClass?.simpleName,
            )
        }
        return DefaultErrorHandler(countingRecoverer, backOff).apply {
            // Repetir não resolve violação de dados (ex.: campo nulo): não adianta esperar.
            // (Falha de desserialização já é "sem retry" por padrão no Spring Kafka.)
            addNotRetryableExceptions(DataIntegrityViolationException::class.java)
            setRetryListeners({ record, ex, attempt ->
                log.warn(
                    "evento=falha_tentativa partition={} offset={} tentativa={} erro={}",
                    record.partition(), record.offset(), attempt, ex?.message,
                )
            })
        }
    }
}
