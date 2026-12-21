package com.taca.shipment.shipment.persistence;

import com.taca.shipment.shipment.domain.ShipmentStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import java.util.Optional;
import java.util.UUID;

public interface ShipmentRepository extends JpaRepository<ShipmentEntity, UUID> {
    Optional<ShipmentEntity> findByOrderIdAndShopId(String orderId, String shopId);

    Optional<ShipmentEntity> findByOrderId(String orderId);

    Optional<ShipmentEntity> findByTrackingCodeAndCarrier(String trackingCode,
            com.taca.shipment.shipment.domain.Carrier carrier);

    boolean existsByOrderIdAndShopId(String orderId, String shopId);

    java.util.List<ShipmentEntity> findTop100ByStatusOrderByUpdatedAtAsc(
            com.taca.shipment.shipment.domain.ShipmentStatus status);

    @Query("""
        select s
        from ShipmentEntity s
        where (:status is null or s.status = :status)
            and (
                :query is null
                or lower(s.orderId) like concat('%', lower(:query), '%')
                or (s.orderCode is not null and lower(s.orderCode) like concat('%', lower(:query), '%'))
                or (s.trackingCode is not null and lower(s.trackingCode) like concat('%', lower(:query), '%'))
                or lower(s.shopId) like concat('%', lower(:query), '%')
            )
        order by s.createdAt desc, s.id desc
        """)
    Page<ShipmentEntity> findAllForAdmin(
            @Param("status") ShipmentStatus status,
            @Param("query") String query,
            Pageable pageable);
}
