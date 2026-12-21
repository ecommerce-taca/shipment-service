package com.taca.shipment.shipment.api;

import com.taca.shipment.common.api.ApiResponse;
import com.taca.shipment.common.error.ShipmentException;
import com.taca.shipment.common.id.ShipmentIds;
import com.taca.shipment.shipment.domain.ShipmentCommandService;
import com.taca.shipment.shipment.domain.ShipmentStatus;
import com.taca.shipment.shipment.persistence.ShipmentEntity;
import com.taca.shipment.shipment.persistence.ShipmentEventEntity;
import com.taca.shipment.shipment.persistence.ShipmentEventRepository;
import com.taca.shipment.shipment.persistence.ShipmentRepository;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/admin/shipments")
public class AdminShipmentController {

    private static final Set<String> ALLOWED_ROLES = Set.of("SUPER_ADMIN", "SUPPORT_VIEWER");

    private final ShipmentRepository shipments;
    private final ShipmentEventRepository events;
    private final ShipmentCommandService commands;

    public AdminShipmentController(ShipmentRepository shipments,
            ShipmentEventRepository events,
            ShipmentCommandService commands) {
        this.shipments = shipments;
        this.events = events;
        this.commands = commands;
    }

    @GetMapping
    public Map<String, Object> list(
            @RequestHeader(value = "X-User-ID", required = false) String userId,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String q,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "20") int size,
            @RequestHeader(value = "X-Request-ID", required = false) String rid) {
        requireAdminRead(userId, roles);
        if (page < 1 || size < 1 || size > 100) {
            throw new ShipmentException("SHIPMENT_INVALID_INPUT", "page/size không hợp lệ", HttpStatus.BAD_REQUEST);
        }
        ShipmentStatus parsedStatus = parseStatus(status);
        String normalizedQuery = (q == null || q.isBlank()) ? null : q.strip();
        Page<ShipmentEntity> result = shipments.findAllForAdmin(parsedStatus, normalizedQuery, PageRequest.of(page - 1, size));

        List<Map<String, Object>> data = result.getContent().stream().map(commands::view).toList();
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("request_id", requestId(rid));
        meta.put("page", page);
        meta.put("size", size);
        meta.put("total", result.getTotalElements());
        meta.put("total_pages", result.getTotalPages() == 0 ? 1 : result.getTotalPages());

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("data", data);
        response.put("meta", meta);
        return response;
    }

    @GetMapping("/{shipmentId}")
    public ApiResponse<Map<String, Object>> detail(
            @PathVariable String shipmentId,
            @RequestHeader(value = "X-User-ID", required = false) String userId,
            @RequestHeader(value = "X-User-Roles", required = false) String roles,
            @RequestHeader(value = "X-Request-ID", required = false) String rid) {
        requireAdminRead(userId, roles);
        UUID parsedId;
        try {
            parsedId = ShipmentIds.parse(shipmentId);
        } catch (IllegalArgumentException ex) {
            throw new ShipmentException("SHIPMENT_NOT_FOUND", "Shipment not found", HttpStatus.NOT_FOUND);
        }
        ShipmentEntity entity = shipments.findById(parsedId)
                .orElseThrow(() -> new ShipmentException("SHIPMENT_NOT_FOUND", "Shipment not found", HttpStatus.NOT_FOUND));
        Map<String, Object> view = new LinkedHashMap<>(commands.view(entity));
        List<Map<String, Object>> timeline = events.findByShipmentIdOrderByOccurredAtAsc(entity.getId()).stream()
                .map(this::eventView)
                .toList();
        view.put("timeline", timeline);
        return ApiResponse.of(view, requestId(rid));
    }

    static void requireAdminRead(String userId, String roles) {
        if (userId == null || userId.isBlank()) {
            throw new ShipmentException("SHIPMENT_UNAUTHENTICATED", "Thiếu actor context", HttpStatus.UNAUTHORIZED);
        }
        boolean allowed = roles != null && Arrays.stream(roles.split(","))
                .map(String::trim)
                .anyMatch(ALLOWED_ROLES::contains);
        if (!allowed) {
            throw new ShipmentException("SHIPMENT_FORBIDDEN", "Không có quyền xem vận đơn quản trị", HttpStatus.FORBIDDEN);
        }
    }

    private ShipmentStatus parseStatus(String value) {
        if (value == null || value.isBlank() || "ALL".equalsIgnoreCase(value.strip())) {
            return null;
        }
        try {
            return ShipmentStatus.valueOf(value.strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException ex) {
            throw new ShipmentException("SHIPMENT_INVALID_INPUT", "status không hợp lệ", HttpStatus.BAD_REQUEST);
        }
    }

    private Map<String, Object> eventView(ShipmentEventEntity e) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("status", e.getCanonicalStatus().name());
        m.put("occurred_at", e.getOccurredAt().toInstant(ZoneOffset.UTC).toString());
        m.put("source", e.getSource());
        m.put("note", e.getDescriptionSafe());
        return m;
    }

    private String requestId(String value) {
        return value == null || value.isBlank() ? UUID.randomUUID().toString() : value;
    }
}
