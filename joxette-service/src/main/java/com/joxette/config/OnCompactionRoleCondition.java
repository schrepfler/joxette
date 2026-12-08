package com.joxette.config;

import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;

import java.util.List;

/** Backs {@link ConditionalOnCompactionRole}: binds {@code joxette.roles} from any property source. */
class OnCompactionRoleCondition implements Condition {

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        List<String> roles = Binder.get(context.getEnvironment())
                .bind("joxette.roles", Bindable.listOf(String.class))
                .orElse(List.of());
        return NodeRoles.effective(roles).contains(NodeRoles.COMPACTION);
    }
}
