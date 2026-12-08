package com.joxette.config;

import org.springframework.context.annotation.Conditional;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Registers the bean only when this node has the {@code compaction} role in
 * {@code joxette.roles} (unset, empty or {@code all} count as having it). Evaluated once at
 * context refresh. Combine with {@code @ConditionalOnProperty("joxette.compaction.enabled")}
 * where the bean should also follow that switch.
 */
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Conditional(OnCompactionRoleCondition.class)
public @interface ConditionalOnCompactionRole {
}
