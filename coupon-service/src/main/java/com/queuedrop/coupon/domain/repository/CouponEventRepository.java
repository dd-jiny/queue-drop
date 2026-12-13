package com.queuedrop.coupon.domain.repository;

import com.queuedrop.coupon.domain.model.CouponEvent;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

/** 쿠폰 이벤트 영속성 포트. */
public interface CouponEventRepository {

    CouponEvent save(CouponEvent event);

    Optional<CouponEvent> findById(long id);

    /** 여러 이벤트 일괄 조회. 없는 id 는 결과에서 빠진다. 기본 구현은 단건 조회 반복 — 영속 구현은 한 번에 조회한다 */
    default List<CouponEvent> findAllById(Collection<Long> ids) {
        return ids.stream().map(this::findById).flatMap(Optional::stream).toList();
    }
}
