package com.queuedrop.queue.presentation.listener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.willAnswer;

import com.queuedrop.common.event.DropCreated;
import com.queuedrop.common.event.Topics;
import com.queuedrop.common.test.container.KafkaContainerConfig;
import com.queuedrop.common.test.container.RedisContainerConfig;
import com.queuedrop.queue.application.dto.QueueMetaRegisterCommand;
import com.queuedrop.queue.application.service.QueueMetaRegisterService;
import com.queuedrop.queue.support.KafkaTopicReadiness;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.testcontainers.kafka.KafkaContainer;

/**
 * 리스너 실패 정책 (E-36): 저장 실패 시 1초 간격 3회 재시도 후 drop.created.DLT 로 보내고 다음 메시지를 처리한다.
 * 역직렬화 실패는 재시도 없이 바로 DLT (원본 바이트). 저장(Redis) 실패를 흉내 내려고 QueueMetaRegisterService 를 Mock 으로 바꾼다.
 */
@SpringBootTest(properties = "queue.admission.scheduler-enabled=false")
@Import({RedisContainerConfig.class, KafkaContainerConfig.class,
        DropCreatedListenerIntegrationTest.TopicConfig.class})
class DropCreatedListenerRetryIntegrationTest {

    private static final Long FAILING_DROP = 201L;
    private static final Long NEXT_DROP = 202L;
    private static final Long AFTER_POISON_DROP = 203L;
    /** 1초 간격 3회 재시도(약 3초) + DLT 발행 + 수신 여유 */
    private static final Duration DLT_WAIT = Duration.ofSeconds(25);

    @Autowired KafkaTemplate<String, Object> kafkaTemplate;
    @Autowired KafkaContainer kafka;
    @MockitoBean QueueMetaRegisterService registerService;

    private final Map<Long, List<Instant>> calls = new ConcurrentHashMap<>();

    @BeforeEach
    void setUp() {
        // Given (공통) — FAILING_DROP 은 Redis 장애처럼 항상 실패, 그 외는 성공
        willAnswer(invocation -> {
            QueueMetaRegisterCommand cmd = invocation.getArgument(0);
            calls.computeIfAbsent(cmd.dropId(), id -> new CopyOnWriteArrayList<>()).add(Instant.now());
            if (FAILING_DROP.equals(cmd.dropId())) {
                throw new QueryTimeoutException("redis down (테스트 주입)");
            }
            return null;
        }).given(registerService).register(any());
    }

    private void publish(Long dropId) throws Exception {
        Instant openAt = Instant.now().plus(Duration.ofHours(1));
        DropCreated event = new DropCreated(dropId, 3L, "한정판 스니커즈", 100, 10, openAt, openAt.plus(Duration.ofHours(2)));
        KafkaTopicReadiness.awaitTopicMetadata(kafkaTemplate, Topics.DROP_CREATED, Topics.DROP_CREATED_DLT);
        kafkaTemplate.send(Topics.DROP_CREATED, String.valueOf(dropId), event).get(5, TimeUnit.SECONDS);
    }

    private List<Instant> callsOf(Long dropId) {
        return calls.getOrDefault(dropId, List.of());
    }

    private KafkaConsumer<String, byte[]> dltReader() {
        var consumer = new KafkaConsumer<String, byte[]>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlt-reader-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class));
        consumer.subscribe(List.of(Topics.DROP_CREATED_DLT));
        return consumer;
    }

    private static List<ConsumerRecord<String, byte[]>> withKey(List<ConsumerRecord<String, byte[]>> records, String key) {
        return records.stream().filter(r -> key.equals(r.key())).toList();
    }

    @Test
    @DisplayName("[T3-22] 저장이 계속 실패하면 1초 간격으로 3회 재시도(총 4회) 후 drop.created.DLT 로 보내고 다음 메시지를 처리한다 (E-36)")
    void retriesThreeTimesThenDeadLetters() throws Exception {
        try (var dlt = dltReader()) {
            List<ConsumerRecord<String, byte[]>> received = new ArrayList<>();

            // When — 파티션 1개라 202 는 201 의 재시도가 끝난 뒤에 처리된다
            publish(FAILING_DROP);
            publish(NEXT_DROP);

            // Then — 다음 메시지 처리
            await().atMost(DLT_WAIT).pollInterval(Duration.ofMillis(100))
                    .until(() -> !callsOf(NEXT_DROP).isEmpty());
            List<Instant> failing = callsOf(FAILING_DROP);
            assertThat(failing).hasSize(4);
            // 1초 간격 재시도: 첫 호출 ~ 마지막 재시도 사이가 3초 가까이 걸린다 (지터 여유 0.5초)
            assertThat(Duration.between(failing.getFirst(), failing.getLast()))
                    .isGreaterThanOrEqualTo(Duration.ofMillis(2_500));
            assertThat(callsOf(NEXT_DROP)).hasSize(1);

            // Then — 실패 메시지는 DLT 에 같은 key 1건 (JSON 그대로), 성공 메시지는 DLT 에 없다
            String key = String.valueOf(FAILING_DROP);
            await().atMost(DLT_WAIT).pollInterval(Duration.ofMillis(100)).until(() -> {
                dlt.poll(Duration.ofMillis(100)).forEach(received::add);
                return !withKey(received, key).isEmpty();
            });
            assertThat(withKey(received, key)).hasSize(1);
            assertThat(new String(withKey(received, key).getFirst().value(), StandardCharsets.UTF_8))
                    .contains("\"dropId\":" + FAILING_DROP);
            assertThat(withKey(received, String.valueOf(NEXT_DROP))).isEmpty();
        }
    }

    @Test
    @DisplayName("[T3-22] 역직렬화 실패(JSON 아닌 바이트)는 재시도 없이 drop.created.DLT 로 원본 바이트 그대로 가고, 뒤이은 메시지는 처리된다 (E-36)")
    void poisonPillGoesToDltWithOriginalBytes() throws Exception {
        // Given — JSON 이 아닌 바이트
        String key = "poison:" + UUID.randomUUID();
        byte[] poison = new byte[] {0x00, (byte) 0xFF, 0x7B, 0x6E, 0x6F, 0x74, 0x2D, 0x6A, 0x73, 0x6F, 0x6E};

        try (var dlt = dltReader();
             var rawProducer = new KafkaProducer<String, byte[]>(Map.of(
                     ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                     ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                     ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {
            List<ConsumerRecord<String, byte[]>> received = new ArrayList<>();
            KafkaTopicReadiness.awaitTopicMetadata(kafkaTemplate, Topics.DROP_CREATED, Topics.DROP_CREATED_DLT);

            // When — poison pill, 이어서 정상 메시지 (파티션 1개라 순서대로 처리)
            long sentAt = System.nanoTime();
            rawProducer.send(new ProducerRecord<>(Topics.DROP_CREATED, key, poison)).get(5, TimeUnit.SECONDS);
            publish(AFTER_POISON_DROP);

            // Then — DLT 에 같은 key 1건, 값은 원본 바이트, 재시도 없이
            await().atMost(DLT_WAIT).pollInterval(Duration.ofMillis(100)).until(() -> {
                dlt.poll(Duration.ofMillis(100)).forEach(received::add);
                return !withKey(received, key).isEmpty();
            });
            long elapsedMs = Duration.ofNanos(System.nanoTime() - sentAt).toMillis();
            List<ConsumerRecord<String, byte[]>> records = withKey(received, key);
            assertThat(records).hasSize(1);
            assertThat(records.getFirst().value()).as("DLT 값이 원본 바이트와 같아야 한다").isEqualTo(poison);
            assertThat(elapsedMs).as("재시도(최소 3초) 없이 DLT 로 가야 한다").isLessThan(2_500L);
            Header exception = records.getFirst().headers().lastHeader("kafka_dlt-exception-fqcn");
            assertThat(exception).isNotNull();
            assertThat(new String(exception.value(), StandardCharsets.UTF_8)).contains("DeserializationException");

            // Then — 파티션이 막히지 않았다
            await().atMost(DLT_WAIT).pollInterval(Duration.ofMillis(100))
                    .until(() -> !callsOf(AFTER_POISON_DROP).isEmpty());
        }
    }
}
