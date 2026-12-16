package com.warehouse;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.multipart.MaxUploadSizeExceededException;

public final class Api extends RuntimeException {
    final HttpStatus status;
    final String code;

    Api(HttpStatus status, String code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }

    static Api bad(String message) { return new Api(HttpStatus.BAD_REQUEST, "INVALID_INPUT", message); }
    static Api missing(String message) { return new Api(HttpStatus.NOT_FOUND, "NOT_FOUND", message); }
    static Api deny(String message) { return new Api(HttpStatus.FORBIDDEN, "DENIED", message); }
    static Api conflict(String message) { return new Api(HttpStatus.CONFLICT, "CONFLICT", message); }
    static Api unavailable(String message) { return new Api(HttpStatus.SERVICE_UNAVAILABLE, "UNAVAILABLE", message); }

    static String requestId() {
        String id = MDC.get("requestId");
        return id == null ? UUID.randomUUID().toString() : id;
    }

    static Map<String, String> error(String code, String message) {
        return Map.of("code", code, "message", message, "requestId", requestId());
    }

    @RestControllerAdvice
    static class Errors {
        @ExceptionHandler(Api.class)
        ResponseEntity<?> known(Api error) {
            return ResponseEntity.status(error.status).body(Api.error(error.code, error.getMessage()));
        }

        @ExceptionHandler({HttpMessageNotReadableException.class, IllegalArgumentException.class,
            org.springframework.web.bind.MissingServletRequestParameterException.class})
        ResponseEntity<?> malformed(Exception ignored) {
            return known(Api.bad("请求内容或参数格式无效"));
        }

        @ExceptionHandler(MaxUploadSizeExceededException.class)
        ResponseEntity<?> oversized(MaxUploadSizeExceededException ignored) {
            return ResponseEntity.status(413).body(Api.error("TOO_LARGE", "文件超过允许的大小"));
        }

        @ExceptionHandler(Exception.class)
        ResponseEntity<?> unexpected(Exception error) {
            org.slf4j.LoggerFactory.getLogger(Errors.class).error(
                "request={} category={}", requestId(), error.getClass().getSimpleName());
            return ResponseEntity.status(500).body(Api.error("INTERNAL", "服务处理失败，请使用请求编号排查"));
        }
    }

    @Component
    @org.springframework.core.annotation.Order(org.springframework.core.Ordered.HIGHEST_PRECEDENCE)
    static class Tracing extends OncePerRequestFilter {
        @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                                  FilterChain chain) throws ServletException, IOException {
            String id = UUID.randomUUID().toString();
            response.setHeader("X-Request-ID", id);
            try (MDC.MDCCloseable ignored = MDC.putCloseable("requestId", id)) {
                chain.doFilter(request, response);
            }
        }
    }
}
