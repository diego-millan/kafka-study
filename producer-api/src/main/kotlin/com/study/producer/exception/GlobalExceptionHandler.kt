package com.study.producer.exception

import jakarta.servlet.http.HttpServletRequest
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.kafka.KafkaException
import org.springframework.http.ResponseEntity
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.web.bind.MethodArgumentNotValidException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice

/** Captura exceções de todos os controllers e as converte em ErrorResponse. */
@RestControllerAdvice
class GlobalExceptionHandler {
    private val log = LoggerFactory.getLogger(javaClass)

    // Falha nas anotações (@NotBlank, @DecimalMin...): junta as mensagens de todos os campos.
    @ExceptionHandler(MethodArgumentNotValidException::class)
    fun handleValidation(ex: MethodArgumentNotValidException, req: HttpServletRequest): ResponseEntity<ErrorResponse> {
        val message = ex.bindingResult.fieldErrors
            .sortedBy { it.field }
            .joinToString("; ") { it.defaultMessage ?: "${it.field} inválido" }
        return badRequest(message, req)
    }

    // Corpo ausente, JSON quebrado ou tipo errado (ex.: amount = "abc").
    @ExceptionHandler(HttpMessageNotReadableException::class)
    fun handleUnreadable(ex: HttpMessageNotReadableException, req: HttpServletRequest): ResponseEntity<ErrorResponse> {
        val raw = ex.message.orEmpty()
        // Campo de Kotlin não-nulo ausente: o Jackson cita o nome do parâmetro na mensagem.
        val missingField = Regex("parameter (\\w+)").find(raw)?.groupValues?.get(1)
        val message = when {
            raw.contains("Required request body is missing") ->
                "Corpo da requisição ausente: envie um JSON com customerId e amount"
            missingField != null -> "Campo obrigatório ausente: $missingField"
            else -> "JSON inválido ou com tipo incorreto: confira os campos customerId (texto) e amount (número)"
        }
        return badRequest(message, req)
    }

    // Kafka fora do ar (ou sem resposta): o envio falha na hora e o cliente recebe 503, não um 500 genérico.
    // ERROR: é problema do sistema, não do cliente.
    @ExceptionHandler(KafkaException::class)
    fun handleKafka(ex: KafkaException, req: HttpServletRequest): ResponseEntity<ErrorResponse> {
        log.error("evento=kafka_indisponivel path={} erro={}", req.requestURI, ex.message, ex)
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(
            ErrorResponse(
                HttpStatus.SERVICE_UNAVAILABLE.value(),
                "Não foi possível publicar o pedido agora. Tente novamente em instantes.",
                req.requestURI,
            ),
        )
    }

    // WARN: erro do cliente (400), não do sistema. Não é ERROR para não gerar alarme falso.
    private fun badRequest(message: String, req: HttpServletRequest): ResponseEntity<ErrorResponse> {
        log.warn("evento=requisicao_invalida path={} motivo={}", req.requestURI, message)
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
            .body(ErrorResponse(HttpStatus.BAD_REQUEST.value(), message, req.requestURI))
    }
}
