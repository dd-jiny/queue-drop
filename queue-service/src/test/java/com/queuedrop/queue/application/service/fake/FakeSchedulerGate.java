package com.queuedrop.queue.application.service.fake;

import com.queuedrop.queue.application.port.SchedulerGate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** 통과 여부를 테스트가 정한다. 요청된 (name, window) 를 기록한다. */
public class FakeSchedulerGate implements SchedulerGate {

    public record Pass(String name, Duration window) {}

    private boolean open = true;
    private RuntimeException failure;
    private final List<Pass> requests = new ArrayList<>();

    @Override
    public boolean tryPass(String name, Duration window) {
        requests.add(new Pass(name, window));
        if (failure != null) {
            throw failure;
        }
        return open;
    }

    /** tryPass 가 이 예외를 던지게 한다 (Redis 장애 흉내, null 이면 복구) */
    public void failWith(RuntimeException failure) {
        this.failure = failure;
    }

    public void close() {
        this.open = false;
    }

    public List<Pass> requests() {
        return List.copyOf(requests);
    }
}
