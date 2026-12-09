package com.joxette.management;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.db.SchemaManager;
import com.joxette.index.EntityIndexScrubService;
import com.joxette.replay.KnownEntitiesRepository;
import com.joxette.replay.MessageRouter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.sql.Connection;
import java.util.List;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Spec 8.3: deleting an entity type removes its config and publishes the change, reloads this node's router (local
 * recorders stop naming the type), then scrubs the general rows naming it and drops the table under the scrub's locks.
 * 404 only when neither config nor table exists, so a delete that failed with 409 can be repeated.
 */
class EntityControllerDeleteTypeTest {

    final ConfigRepository config = mock(ConfigRepository.class);
    final SchemaManager schemaManager = mock(SchemaManager.class);
    final ConfigEventBus eventBus = mock(ConfigEventBus.class);
    final MessageRouter router = mock(MessageRouter.class);
    final EntityIndexScrubService scrub = mock(EntityIndexScrubService.class);
    MockMvc mvc;

    @BeforeEach
    void setUp() throws Exception {
        EntityController controller = new EntityController(config, schemaManager, eventBus,
                mock(KnownEntitiesRepository.class), mock(Connection.class), scrub, router);
        mvc = MockMvcBuilders.standaloneSetup(controller).setControllerAdvice(new GlobalExceptionHandler()).build();
        doAnswer(inv -> {
            inv.<EntityIndexScrubService.SqlAction>getArgument(3).run();
            return null;
        }).when(scrub).scrubThenDrop(eq("order"), anyCollection(), anyBoolean(), any());
    }

    EntitySourceConfig source(String topic) {
        EntitySourceConfig s = mock(EntitySourceConfig.class);
        when(s.topic()).thenReturn(topic);
        return s;
    }

    @Test
    void configAndPublish_thenRouterReload_thenScrubAndDrop() throws Exception {
        when(config.findEntityType("order")).thenReturn(Optional.of(new EntityTypeConfig("order", 256, null)));
        List<EntitySourceConfig> sources = List.of(source("shop.orders"), source("shop.refunds"));
        when(config.listSources("order")).thenReturn(sources);
        when(config.deleteEntityType("order")).thenReturn(true);

        mvc.perform(delete("/entities/order")).andExpect(status().isNoContent());

        InOrder order = inOrder(config, eventBus, router, scrub, schemaManager);
        order.verify(config).deleteEntityType("order");
        order.verify(eventBus).publishEntityConfig(any());
        order.verify(router).reload();
        order.verify(scrub).scrubThenDrop(eq("order"), eq(List.of("shop.orders", "shop.refunds")), eq(false), any());
        order.verify(schemaManager).dropEntityTable("order");
    }

    @Test
    void aRepeatAfterA409_findsTheTable_andFinishes() throws Exception {
        when(config.findEntityType("order")).thenReturn(Optional.empty());
        when(scrub.entityTableExists("order")).thenReturn(true);

        mvc.perform(delete("/entities/order")).andExpect(status().isNoContent());

        verify(config, never()).deleteEntityType("order");
        verify(scrub).scrubThenDrop(eq("order"), eq(List.of()), eq(true), any());
        verify(schemaManager).dropEntityTable("order");
    }

    @Test
    void neitherConfigNorTable_is404() throws Exception {
        when(config.findEntityType("order")).thenReturn(Optional.empty());
        when(scrub.entityTableExists("order")).thenReturn(false);

        mvc.perform(delete("/entities/order")).andExpect(status().isNotFound());
        verify(scrub, never()).scrubThenDrop(any(), anyCollection(), anyBoolean(), any());
    }

    @Test
    void aBusyCompactionLock_is409_andTheTableStays() throws Exception {
        when(config.findEntityType("order")).thenReturn(Optional.of(new EntityTypeConfig("order", 256, null)));
        when(config.listSources("order")).thenReturn(List.of());
        doThrow(ConflictException.compactionInProgress("entity:order")).when(scrub)
                .scrubThenDrop(eq("order"), anyCollection(), anyBoolean(), any());

        mvc.perform(delete("/entities/order")).andExpect(status().isConflict());
        verify(schemaManager, never()).dropEntityTable("order");
    }
}
