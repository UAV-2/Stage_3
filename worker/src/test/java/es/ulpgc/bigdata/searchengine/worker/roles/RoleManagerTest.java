package es.ulpgc.bigdata.searchengine.worker.roles;

import es.ulpgc.bigdata.searchengine.common.http.ApiException;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RoleManagerTest {
    @Test
    void rolesAreNormalised() {
        assertEquals(List.of("ingest", "index", "search"), RoleManager.parse(" Search,ingest , INDEX"));
        assertEquals("index,search", RoleManager.normalize("search,index,search"));
        assertEquals(List.of(), RoleManager.parse("none"));
    }

    @Test
    void unknownRoleIsRejected() {
        assertThrows(ApiException.class, () -> RoleManager.parse("ingest,cook"));
    }
}
