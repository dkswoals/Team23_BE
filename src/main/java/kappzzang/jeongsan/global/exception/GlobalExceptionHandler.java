package kappzzang.jeongsan.global.exception;

import io.github.resilience4j.bulkhead.BulkheadFullException;
import kappzzang.jeongsan.global.common.dto.JeongsanApiResponse;
import kappzzang.jeongsan.global.common.enumeration.ErrorType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<JeongsanApiResponse<Void>> MethodArgumentNotValidException(
        MethodArgumentNotValidException exception) {
        log.error("MethodArgumentNotValidException occurred", exception);
        return JeongsanApiResponse.failure(ErrorType.INVALID_INPUT);
    }

    @ExceptionHandler(JeongsanException.class)
    public ResponseEntity<JeongsanApiResponse<Void>> jeongsanExceptionHandler(
        JeongsanException exception) {
        log.error("Jeongsan Exception occurred", exception);
        return JeongsanApiResponse.failure(exception.getErrorType());
    }

    @ExceptionHandler(BulkheadFullException.class)
    public ResponseEntity<JeongsanApiResponse<Void>> bulkheadFullExceptionHandler(
        BulkheadFullException exception) {
        // 벌크헤드 거절은 폭주 시 초당 수천 건이 될 수 있어 스택 트레이스 없이 debug로만 남긴다
        log.debug("Request rejected by bulkhead: {}", exception.getMessage());
        return JeongsanApiResponse.failure(ErrorType.RECEIPT_ANALYSIS_BUSY);
    }
}
