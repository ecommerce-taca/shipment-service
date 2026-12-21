package com.taca.shipment.shipment.api;

import com.taca.shipment.common.error.ShipmentException;
import com.taca.shipment.shipment.domain.ShipmentCommandService;
import com.taca.shipment.shipment.domain.ShipmentStatus;
import com.taca.shipment.shipment.persistence.ShipmentEntity;
import com.taca.shipment.shipment.persistence.ShipmentEventRepository;
import com.taca.shipment.shipment.persistence.ShipmentRepository;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AdminShipmentControllerTest {

    @Test
    void requireAdminRead_allowsSuperAdminAndSupportViewer() {
        AdminShipmentController.requireAdminRead("u-1", "SUPER_ADMIN");
        AdminShipmentController.requireAdminRead("u-2", "SUPPORT_VIEWER");
    }

    @Test
    void requireAdminRead_rejectsMissingUserOrBuyerRole() {
        assertThrows(ShipmentException.class, () -> AdminShipmentController.requireAdminRead(null, "SUPER_ADMIN"));
        assertThrows(ShipmentException.class, () -> AdminShipmentController.requireAdminRead("u-1", "BUYER,SELLER"));
    }

    @Test
    void list_returnsPagedShipments() {
        ShipmentRepository repo = mock(ShipmentRepository.class);
        ShipmentEventRepository eventRepo = mock(ShipmentEventRepository.class);
        ShipmentCommandService commands = mock(ShipmentCommandService.class);
        AdminShipmentController controller = new AdminShipmentController(repo, eventRepo, commands);

        ShipmentEntity entity = mock(ShipmentEntity.class);
        when(repo.findAllForAdmin(eq(ShipmentStatus.IN_TRANSIT), eq("TRK"), eq(PageRequest.of(0, 20))))
                .thenReturn(new PageImpl<>(List.of(entity), PageRequest.of(0, 20), 1));
        when(commands.view(entity)).thenReturn(Map.of("tracking_code", "TRK-1", "status", "IN_TRANSIT"));

        Map<String, Object> res = controller.list("u-1", "SUPER_ADMIN", "IN_TRANSIT", " TRK ", 1, 20, "req-1");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> data = (List<Map<String, Object>>) res.get("data");
        assertEquals(1, data.size());
        assertEquals("TRK-1", data.get(0).get("tracking_code"));
    }
}
