package com.queuedrop.gateway.error;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.queuedrop.gateway.auth.ErrorResponseWriter;
import java.time.Duration;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.netty.internal.shaded.reactor.pool.PoolAcquireTimeoutException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** 업스트림 커넥션 풀 획득 대기 초과 → 503 GATEWAY_UPSTREAM_BUSY (E-72). 그 외 예외는 다음 핸들러로 넘긴다 */
class UpstreamBusyExceptionHandlerTest {

    private final JsonMapper jsonMapper = JsonMapper.builder().build();
    private final UpstreamBusyExceptionHandler handler = new UpstreamBusyExceptionHandler(new ErrorResponseWriter(jsonMapper));

    private static MockServerWebExchange exchange() {
        return MockServerWebExchange.from(MockServerHttpRequest.post("/api/queue/drops/1/enter"));
    }

    private void assertUpstreamBusy(MockServerWebExchange exchange) {
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(exchange.getResponse().getHeaders().getContentType()).isEqualTo(MediaType.APPLICATION_JSON);
        JsonNode json = jsonMapper.readTree(exchange.getResponse().getBodyAsString().block());
        assertThat(json.get("code").asString()).isEqualTo("GATEWAY_UPSTREAM_BUSY");
        assertThat(json.get("message").asString()).isEqualTo("요청이 많아 잠시 후 다시 시도해 주세요.");
    }

    @Test
    @DisplayName("[E-72] 풀 획득 대기 초과(PoolAcquireTimeoutException)는 503 GATEWAY_UPSTREAM_BUSY JSON 으로 응답한다")
    void poolAcquireTimeoutIs503() {
        // Given
        MockServerWebExchange exchange = exchange();

        // When
        handler.handle(exchange, new PoolAcquireTimeoutException(Duration.ofSeconds(1))).block();

        // Then
        assertUpstreamBusy(exchange);
    }

    @Test
    @DisplayName("[E-72] 원인(cause) 사슬 안쪽에 감싸진 PoolAcquireTimeoutException 도 503 으로 응답한다")
    void wrappedPoolAcquireTimeoutIs503() {
        // Given — 두 겹으로 감싼다
        MockServerWebExchange exchange = exchange();
        Throwable wrapped = new IllegalStateException("outer",
                new RuntimeException("middle", new PoolAcquireTimeoutException(Duration.ofSeconds(1))));

        // When
        handler.handle(exchange, wrapped).block();

        // Then
        assertUpstreamBusy(exchange);
    }

    @Test
    @DisplayName("[E-72] 다른 예외(일반 TimeoutException 포함)는 처리하지 않고 같은 예외로 위임하며 응답 상태를 건드리지 않는다")
    void otherExceptionsAreDelegated() {
        // Given
        MockServerWebExchange exchange = exchange();
        TimeoutException other = new TimeoutException("response timeout");

        // When / Then
        assertThatThrownBy(() -> handler.handle(exchange, other).block()).hasCause(other);
        assertThat(exchange.getResponse().getStatusCode()).isNull();
    }

    @Test
    @DisplayName("[E-72] 자기 자신을 원인으로 가리키는 순환 사슬에서도 무한 루프 없이 위임한다")
    void cyclicCauseChainDoesNotLoop() {
        // Given — a → b → a
        RuntimeException a = new RuntimeException("a");
        RuntimeException b = new RuntimeException("b", a);
        a.initCause(b);

        // When / Then
        assertThat(UpstreamBusyExceptionHandler.isPoolAcquireTimeout(a)).isFalse();
    }

    @Test
    @DisplayName("[E-72] 응답이 이미 커밋됐으면 풀 대기 초과라도 쓰지 않고 위임한다")
    void committedResponseIsDelegated() {
        // Given
        MockServerWebExchange exchange = exchange();
        exchange.getResponse().setComplete().block();
        PoolAcquireTimeoutException ex = new PoolAcquireTimeoutException(Duration.ofSeconds(1));

        // When / Then
        assertThatThrownBy(() -> handler.handle(exchange, ex).block()).hasCause(ex);   // 체크 예외라 block() 이 감싼다
    }
}
