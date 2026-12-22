package com.joxette.streams.recipes;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.support.DuckDBTestSupport;
import com.sol.parser.SolParseException;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SolRecipeRepositoryTest {

    private Connection conn;
    private SolRecipeRepository repo;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        repo = new SolRecipeRepository(DSL.using(conn, SQLDialect.DUCKDB), conn);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (conn != null && !conn.isClosed()) conn.close();
    }

    @Test
    void crudRoundTrip() {
        SolRecipe created = repo.create("my-cap", "My cap", "set {{t:tag}}.pace = {{d:duration}}", List.of("tag", "gap"));
        assertThat(created.builtIn()).isFalse();
        assertThat(created.appliesTo()).containsExactly("tag", "gap");
        assertThat(created.placeholders()).containsExactly(
                new SolRecipe.Placeholder("t", "tag"), new SolRecipe.Placeholder("d", "duration"));
        assertThat(created.createdAt()).isNotNull();

        SolRecipe updated = repo.update("my-cap", "Renamed", "replace {{t:tag}} with null", List.of("tag"));
        assertThat(updated.name()).isEqualTo("Renamed");
        assertThat(updated.placeholders()).hasSize(1);
        assertThat(updated.createdAt()).isEqualTo(created.createdAt());
        assertThat(repo.find("my-cap")).isPresent();

        repo.delete("my-cap");
        assertThat(repo.find("my-cap")).isEmpty();
        assertThatThrownBy(() -> repo.delete("my-cap")).isInstanceOf(ResourceNotFoundException.class);
        assertThatThrownBy(() -> repo.update("my-cap", "x", "replace {{t:tag}} with null", List.of("tag")))
                .isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void duplicateIdConflicts() {
        repo.create("dup", "Dup", "replace {{t:tag}} with null", List.of("tag"));
        assertThatThrownBy(() -> repo.create("dup", "Dup", "replace {{t:tag}} with null", List.of("tag")))
                .isInstanceOf(ConflictException.class);
    }

    @Test
    void builtInsAreListedFirstAndReadOnly() {
        repo.create("aaa", "Zeta", "replace {{t:tag}} with null", List.of("tag"));
        repo.create("bbb", "Alpha", "replace {{t:tag}} with null", List.of("tag"));
        List<SolRecipe> all = repo.list();
        int builtIns = BuiltInRecipes.ALL.size();
        assertThat(all.subList(0, builtIns)).allMatch(SolRecipe::builtIn);
        assertThat(all.subList(builtIns, all.size())).extracting(SolRecipe::name).containsExactly("Alpha", "Zeta");
        assertThat(repo.find("builtin-keep-where")).get().extracting(SolRecipe::builtIn).isEqualTo(true);

        assertThatThrownBy(() -> repo.create("builtin-x", "x", "replace {{t:tag}} with null", List.of("tag")))
                .isInstanceOf(ConflictException.class);
        assertThatThrownBy(() -> repo.update("builtin-keep-where", "x", "replace {{t:tag}} with null", List.of("tag")))
                .isInstanceOf(ConflictException.class);
        assertThatThrownBy(() -> repo.delete("builtin-keep-where")).isInstanceOf(ConflictException.class);
    }

    @Test
    void builtInTemplatesAllValidate() {
        for (SolRecipe r : BuiltInRecipes.ALL) {
            SolRecipe.validate(r.template(), r.appliesTo());
            assertThat(r.id()).startsWith("builtin-");
            assertThat(r.placeholders()).isNotEmpty();
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "least({{t:tag}}.dt, {{cap:duration}})|t:tag,cap:duration",
            "{{a:tag}} {{a:tag}} {{b:number}}|a:tag,b:number",
            "x {{s:string}} {{e:event}}|s:string,e:event"})
    void placeholdersAreParsed(String template, String expected) {
        List<String> got = SolRecipe.placeholders(template).stream().map(p -> p.name() + ":" + p.type()).toList();
        assertThat(got).containsExactly(expected.split(","));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "set {{t:tag}}.pace =|tag|parse",
            "set {{t:tag}}.pace = 1s|tag|ok",
            "replace {{x:color}} with null|tag|validation",
            "replace {{x:tag}} with null|bogus|validation",
            "replace {{x:tag}} with null||validation"})
    void invalidTemplatesAre400(String template, String appliesTo, String outcome) {
        List<String> applies = appliesTo == null ? List.of() : List.of(appliesTo);
        switch (outcome) {
            case "parse" -> assertThatThrownBy(() -> SolRecipe.validate(template, applies)).isInstanceOf(SolParseException.class);
            case "validation" -> assertThatThrownBy(() -> SolRecipe.validate(template, applies)).isInstanceOf(ValidationException.class);
            default -> SolRecipe.validate(template, applies);
        }
    }

    /** Templates the stream editor makes from its own edits (ui/.../recipeDraft.ts). */
    @ParameterizedTest
    @ValueSource(strings = {
            "set {{target:tag}}.pace = least({{target:tag}}.dt, {{duration:duration}})",
            "set after({{target:tag}}).pace = least(after({{target:tag}}).dt, 2 s)",
            "set {{target:tag}}.pace = {{target:tag}}.dt / {{number:number}}",
            "filter duration({{from:tag}}, {{target:tag}}) > {{duration:duration}}",
            "filter {{event:event}} in SEQ.name",
            "filter {{target:tag}}[0].{{field:field}} = {{value:value}}",
            // next to an event named like a word of SOL, the word stays
            "replace {{target:tag}} with null"})
    void editorTemplatesValidate(String template) {
        SolRecipe.validate(template, List.of("tag", "chip"));
    }

    @Test
    void afterOnAGapStillValidates() {
        SolRecipe.validate("set after({{t:tag}}).pace = 0s", List.of("gap"));
    }
}
