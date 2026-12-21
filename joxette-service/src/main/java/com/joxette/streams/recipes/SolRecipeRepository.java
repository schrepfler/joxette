package com.joxette.streams.recipes;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.ResourceNotFoundException;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.Record;
import org.jooq.Table;
import org.jooq.impl.DSL;
import org.springframework.stereotype.Repository;

import java.sql.Connection;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * Built-in recipes (code) plus user recipes in the plain-DuckDB {@code sol_recipes} table.
 * Statements run under {@code synchronized(duckDB)}; create/update hold it across check-then-write.
 * {@code applies_to} is written with {@code string_split} and read with {@code array_to_string}.
 */
@Repository
public class SolRecipeRepository {

    private static final Table<?> TBL = DSL.table(DSL.name("sol_recipes"));
    private static final Field<String> F_ID = DSL.field(DSL.name("id"), String.class);
    private static final Field<String> F_NAME = DSL.field(DSL.name("name"), String.class);
    private static final Field<String> F_TEMPLATE = DSL.field(DSL.name("template"), String.class);
    private static final Field<String> F_APPLIES_TO = DSL.field(DSL.name("applies_to"), String.class);
    private static final Field<String> F_APPLIES_TO_STR = DSL.field("array_to_string(applies_to, ',')", String.class).as("applies_to_str");
    private static final Field<OffsetDateTime> F_CREATED_AT = DSL.field(DSL.name("created_at"), OffsetDateTime.class);
    private static final Field<OffsetDateTime> F_UPDATED_AT = DSL.field(DSL.name("updated_at"), OffsetDateTime.class);

    private final DSLContext dsl;
    private final Connection duckDB;

    public SolRecipeRepository(DSLContext dsl, Connection duckDB) {
        this.dsl = dsl;
        this.duckDB = duckDB;
    }

    /** Built-ins first, then saved recipes by name. */
    public List<SolRecipe> list() {
        List<SolRecipe> all = new ArrayList<>(BuiltInRecipes.ALL);
        synchronized (duckDB) {
            all.addAll(dsl.select(F_ID, F_NAME, F_TEMPLATE, F_APPLIES_TO_STR, F_CREATED_AT, F_UPDATED_AT)
                    .from(TBL).orderBy(F_NAME.asc(), F_ID.asc()).fetch(this::map));
        }
        return all;
    }

    public Optional<SolRecipe> find(String id) {
        Optional<SolRecipe> builtIn = BuiltInRecipes.find(id);
        if (builtIn.isPresent()) return builtIn;
        synchronized (duckDB) {
            return dsl.select(F_ID, F_NAME, F_TEMPLATE, F_APPLIES_TO_STR, F_CREATED_AT, F_UPDATED_AT)
                    .from(TBL).where(F_ID.eq(id)).fetchOptional(this::map);
        }
    }

    /**
     * @throws ConflictException if the id exists or is a {@code builtin-} id
     */
    public SolRecipe create(String id, String name, String template, List<String> appliesTo) {
        rejectBuiltIn(id);
        SolRecipe.validate(template, appliesTo);
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
        synchronized (duckDB) {
            if (find(id).isPresent()) throw new ConflictException("Recipe already exists: " + id);
            dsl.insertInto(TBL)
                    .columns(F_ID, F_NAME, F_TEMPLATE, F_APPLIES_TO, F_CREATED_AT, F_UPDATED_AT)
                    .values(DSL.val(id), DSL.val(name), DSL.val(template),
                            DSL.field("string_split({0}, ',')", String.class, DSL.val(String.join(",", appliesTo))),
                            DSL.val(now), DSL.val(now))
                    .execute();
            return find(id).orElseThrow();
        }
    }

    public SolRecipe update(String id, String name, String template, List<String> appliesTo) {
        rejectBuiltIn(id);
        SolRecipe.validate(template, appliesTo);
        synchronized (duckDB) {
            int rows = dsl.update(TBL)
                    .set(F_NAME, name)
                    .set(F_TEMPLATE, template)
                    .set(F_APPLIES_TO, DSL.field("string_split({0}, ',')", String.class, DSL.val(String.join(",", appliesTo))))
                    .set(F_UPDATED_AT, OffsetDateTime.now(ZoneOffset.UTC))
                    .where(F_ID.eq(id)).execute();
            if (rows == 0) throw new ResourceNotFoundException("Recipe not found: " + id);
            return find(id).orElseThrow();
        }
    }

    public void delete(String id) {
        rejectBuiltIn(id);
        synchronized (duckDB) {
            if (dsl.deleteFrom(TBL).where(F_ID.eq(id)).execute() == 0) {
                throw new ResourceNotFoundException("Recipe not found: " + id);
            }
        }
    }

    private static void rejectBuiltIn(String id) {
        if (id != null && id.startsWith("builtin-")) {
            throw new ConflictException("Built-in recipes are read-only: " + id);
        }
    }

    private SolRecipe map(Record r) {
        String template = r.get(F_TEMPLATE);
        String applies = r.get(F_APPLIES_TO_STR);
        List<String> appliesTo = applies == null || applies.isEmpty() ? List.of() : Arrays.asList(applies.split(","));
        OffsetDateTime created = r.get(F_CREATED_AT);
        OffsetDateTime updated = r.get(F_UPDATED_AT);
        return new SolRecipe(r.get(F_ID), r.get(F_NAME), template, appliesTo, SolRecipe.placeholders(template), false,
                created != null ? created.toInstant() : null, updated != null ? updated.toInstant() : null);
    }
}
