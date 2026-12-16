package com.study.producer.exception

import jakarta.servlet.http.HttpServletRequest
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.web.bind.MethodArgumentNotValidException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice

/** Captura exceções de todos os controllers e as converte em ErrorResponse. */
@RestControllerAdvice
class GlobalExceptionHandler {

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

    private fun badRequest(message: String, req: HttpServletRequest) =
        ResponseEntity.status(HttpStatus.BAD_REQUEST)
            .body(ErrorResponse(HttpStatus.BAD_REQUEST.value(), message, req.requestURI))
}
