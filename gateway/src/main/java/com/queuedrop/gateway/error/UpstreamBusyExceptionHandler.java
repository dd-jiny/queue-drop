package com.queuedrop.gateway.error;

import com.queuedrop.gateway.auth.ErrorResponseWriter;
import com.queuedrop.gateway.auth.GatewayErrorCode;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.webflux.error.ErrorWebExceptionHandler;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.netty.internal.shaded.reactor.pool.PoolAcquireTimeoutException;

/**
 * 업스트림 커넥션 풀 획득 대기 초과(acquire-timeout)를 503 GATEWAY_UPSTREAM_BUSY JSON 으로 응답한다 (E-72).
 * 기본 처리(DefaultErrorWebExceptionHandler, order -1)는 500 으로 응답하므로 그보다 앞에 둔다.
 * 그 외 예외는 다음 핸들러로 넘긴다.
 */
@Slf4j
@Component
@Order(-2)
@RequiredArgsConstructor
public class UpstreamBusyExceptionHandler implements ErrorWebExceptionHandler {

    private final ErrorResponseWriter errorWriter;

    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable ex) {
        if (!isPoolAcquireTimeout(ex) || exchange.getResponse().isCommitted()) {
            return Mono.error(ex);
        }
        log.warn("업스트림 커넥션 풀 획득 대기 초과 → 503 path={}", exchange.getRequest().getPath().value());
        return errorWriter.write(exchange, GatewayErrorCode.UPSTREAM_BUSY);
    }

    static boolean isPoolAcquireTimeout(Throwable ex) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable t = ex; t != null && visited.add(t); t = t.getCause()) {
            if (t instanceof PoolAcquireTimeoutException) {
                return true;
            }
        }
        return false;
    }
}
