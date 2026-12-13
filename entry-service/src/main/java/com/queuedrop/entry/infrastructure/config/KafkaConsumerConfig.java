package com.queuedrop.entry.infrastructure.config;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConsumerAwareRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * DB 에 저장하는 컨슈머 실패 정책 (architecture.md 4장, 6.1 ③): 1초 간격 3회 재시도 후 {topic}.DLT.
 * Spring Boot 가 이 CommonErrorHandler 빈을 기본 리스너 컨테이너 팩토리에 적용한다.
 * 역직렬화 실패(DeserializationException)는 기본으로 재시도하지 않는 예외라 바로 DLT 로 간다.
 * DLT 재발행은 JSON·bytes 둘 다 전용 producer 로 max.block.ms 5초를 준다 (E-50, coupon 과 같음) —
 * 공통 producer 의 1초를 물려받으면 첫 DLT 전송이 메타데이터 대기로 실패해 재처리 루프에 들어갈 수 있다.
 * DLT 적재 시 ERROR 로그를 남긴다 (Spring Kafka 가 남겨 주지 않는다).
 * Spring Kafka 4 의 기본 DLT 이름은 {topic}-dlt 라서, Topics.*_DLT({topic}.DLT) 로 보내도록 목적지를 명시한다.
 */
@Slf4j
@Configuration
public class KafkaConsumerConfig implements DisposableBean {

    static final long DLT_MAX_BLOCK_MS = 5_000L;
    static final long RETRY_INTERVAL_MS = 1_000L;
    static final long MAX_RETRIES = 3L;
    static final String DLT_SUFFIX = ".DLT";

    /** 둘 다 빈이 아니다 (KafkaTemplate·ProducerFactory 빈을 더 두면 Boot 자동 구성 빈이 빠진다) → destroy() 에서 닫는다 */
    private DefaultKafkaProducerFactory<String, Object> dltJsonFactory;
    private DefaultKafkaProducerFactory<String, byte[]> dltBytesFactory;

    @Bean
    DefaultErrorHandler kafkaErrorHandler(ProducerFactory<String, Object> producerFactory) {
        Map<String, Object> config = new HashMap<>(producerFactory.getConfigurationProperties());
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, DLT_MAX_BLOCK_MS);
        dltJsonFactory = new DefaultKafkaProducerFactory<>(config);              // 기존 직렬화 설정 그대로
        dltBytesFactory = new DefaultKafkaProducerFactory<>(config, new StringSerializer(), new ByteArraySerializer());

        // 값 타입 순서 매칭: 역직렬화 실패 레코드(byte[])는 원본 바이트 그대로, 나머지는 JSON
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, new KafkaTemplate<>(dltBytesFactory));
        templates.put(Object.class, new KafkaTemplate<>(dltJsonFactory));

        // {topic}.DLT, 원본과 같은 파티션 번호 (DLT 토픽은 원본과 같은 파티션 수로 만든다)
        var recoverer = new DeadLetterPublishingRecoverer(templates,
                (record, exception) -> new TopicPartition(record.topic() + DLT_SUFFIX, record.partition()));
        return new DefaultErrorHandler(loggingRecoverer(recoverer), new FixedBackOff(RETRY_INTERVAL_MS, MAX_RETRIES));
    }

    /** DLT 적재 ERROR 로그 — 로그를 남긴 뒤 원래 recoverer 에 위임한다 (역직렬화 실패도 같은 경로) */
    private static ConsumerAwareRecordRecoverer loggingRecoverer(DeadLetterPublishingRecoverer delegate) {
        return new ConsumerAwareRecordRecoverer() {
            @Override
            public void accept(ConsumerRecord<?, ?> record, Consumer<?, ?> consumer, Exception exception) {
                log.error("DLT 적재 topic={} partition={} offset={} key={}",
                        record.topic(), record.partition(), record.offset(), record.key(), exception);
                delegate.accept(record, consumer, exception);
            }
        };
    }

    @Override
    public void destroy() {
        if (dltJsonFactory != null) {
            dltJsonFactory.destroy();
        }
        if (dltBytesFactory != null) {
            dltBytesFactory.destroy();
        }
    }
}
