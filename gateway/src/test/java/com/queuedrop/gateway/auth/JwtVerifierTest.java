package com.queuedrop.gateway.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import com.queuedrop.gateway.support.TestTokens;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Date;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** 만료 판단은 주입한 Clock 기준이다 — 고정 시각으로 exp 경계를 본다 */
class JwtVerifierTest {

    private static final Instant ISSUED_AT = Instant.parse("2026-12-01T00:00:00Z");
    private static final Instant EXP = ISSUED_AT.plus(Duration.ofHours(1));

    private static String tokenExpiringAt(Instant exp) {
        return Jwts.builder()
                .issuer(TestTokens.ISSUER)
                .subject("42")
                .claim("role", "USER")
                .issuedAt(Date.from(ISSUED_AT))
                .expiration(Date.from(exp))
                .signWith(Keys.hmacShaKeyFor(TestTokens.SECRET.getBytes(StandardCharsets.UTF_8)))
                .compact();
    }

    private static JwtVerifier verifierAt(Instant now) {
        return new JwtVerifier(TestTokens.authProperties(), Clock.fixed(now, ZoneOffset.UTC));
    }

    @Test
    @DisplayName("[보완 Clock] 고정 Clock 이 exp 1ms 전이면 통과하고 사용자 id·역할을 돌려준다")
    void passesJustBeforeExpiry() {
        // Given
        String token = tokenExpiringAt(EXP);
        JwtVerifier verifier = verifierAt(EXP.minusMillis(1));

        // When
        VerifiedUser user = verifier.verify(token);

        // Then
        assertThat(user).isEqualTo(new VerifiedUser(42L, "USER"));
    }

    @Test
    @DisplayName("[보완 Clock] 고정 Clock 이 exp 1ms 후면 EXPIRED_TOKEN 으로 거부한다")
    void rejectsJustAfterExpiry() {
        // Given
        String token = tokenExpiringAt(EXP);
        JwtVerifier verifier = verifierAt(EXP.plusMillis(1));

        // When / Then
        assertThatExceptionOfType(JwtVerificationException.class)
                .isThrownBy(() -> verifier.verify(token))
                .satisfies(e -> assertThat(e.errorCode()).isEqualTo(GatewayErrorCode.EXPIRED_TOKEN));
    }

    @Test
    @DisplayName("[보완 Clock] 시스템 시각으로는 이미 만료된 과거 토큰도 Clock 이 그 시각이면 통과한다 — Clock 이 실제로 쓰인다")
    void usesInjectedClockNotSystemTime() {
        // Given — EXP 는 실행 시점(2026-12 이후) 기준 과거
        String token = tokenExpiringAt(EXP);

        // When / Then
        assertThat(verifierAt(ISSUED_AT).verify(token).userId()).isEqualTo(42L);
    }
}
