package com.joxette.streams.recipes;

import com.joxette.api.error.ResourceNotFoundException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/** CRUD for instance-wide SOL recipe templates; built-ins are listed first and are read-only (409). */
@Tag(name = "SOL recipes", description = "Reusable SOL snippet templates with typed {{name:type}} placeholders.")
@RestController
@RequestMapping("/sol-recipes")
public class SolRecipeController {

    private final SolRecipeRepository repository;

    public SolRecipeController(SolRecipeRepository repository) {
        this.repository = repository;
    }

    public record RecipeRequest(
            @NotBlank @Pattern(regexp = "^[a-z][a-z0-9_-]*$",
                    message = "id must start with a lowercase letter and contain only lowercase letters, digits, hyphens, or underscores")
            String id,
            @NotBlank String name,
            @NotBlank String template,
            List<String> appliesTo) {}

    public record RecipeUpdate(@NotBlank String name, @NotBlank String template, List<String> appliesTo) {}

    @Operation(operationId = "listSolRecipes", summary = "List recipes (built-ins first, then saved by name)")
    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public List<SolRecipe> list() {
        return repository.list();
    }

    @Operation(operationId = "getSolRecipe", summary = "Get a recipe")
    @GetMapping(value = "/{id}", produces = MediaType.APPLICATION_JSON_VALUE)
    public SolRecipe get(@PathVariable String id) {
        return repository.find(id).orElseThrow(() -> new ResourceNotFoundException("Recipe not found: " + id));
    }

    @Operation(operationId = "createSolRecipe", summary = "Save a recipe",
            description = "The template is validated with sample substitutions (400 ERR_SOL_PARSE / ERR_VALIDATION); 409 on an existing or builtin- id.")
    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<SolRecipe> create(@Valid @RequestBody RecipeRequest req) {
        return ResponseEntity.status(201).body(repository.create(req.id(), req.name(), req.template(), req.appliesTo()));
    }

    @Operation(operationId = "updateSolRecipe", summary = "Replace a saved recipe")
    @PutMapping(value = "/{id}", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public SolRecipe update(@PathVariable String id, @Valid @RequestBody RecipeUpdate req) {
        return repository.update(id, req.name(), req.template(), req.appliesTo());
    }

    @Operation(operationId = "deleteSolRecipe", summary = "Delete a saved recipe")
    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(@PathVariable String id) {
        repository.delete(id);
        return ResponseEntity.noContent().build();
    }
}
