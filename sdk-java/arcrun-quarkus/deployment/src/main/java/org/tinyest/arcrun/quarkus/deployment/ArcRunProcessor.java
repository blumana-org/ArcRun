package org.tinyest.arcrun.quarkus.deployment;

import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.UnremovableBeanBuildItem;
import io.quarkus.deployment.Capabilities;
import io.quarkus.deployment.Capability;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.smallrye.health.deployment.spi.HealthBuildItem;
import jakarta.inject.Singleton;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.AnnotationTarget;
import org.jboss.jandex.DotName;
import org.jboss.jandex.MethodInfo;
import org.jboss.jandex.Type;
import org.tinyest.arcrun.quarkus.ArcRunTask;
import org.tinyest.arcrun.quarkus.OnArcRunEvent;
import org.tinyest.arcrun.quarkus.runtime.ArcRunBuildTimeConfig;
import org.tinyest.arcrun.quarkus.runtime.ArcRunProducers;
import org.tinyest.arcrun.quarkus.runtime.ArcRunReadinessCheck;
import org.tinyest.arcrun.quarkus.runtime.ArcRunRecorder;
import org.tinyest.arcrun.quarkus.runtime.ArcRunRoutes;
import org.tinyest.arcrun.quarkus.runtime.ArcRunTraceContextCustomizer;
import org.tinyest.arcrun.worker.ArcRunEvent;
import org.tinyest.arcrun.worker.TaskContext;

class ArcRunProcessor {

    static final String FEATURE = "arcrun";

    private static final DotName TASK = DotName.createSimple(ArcRunTask.class);
    private static final DotName EVENT = DotName.createSimple(OnArcRunEvent.class);
    private static final DotName TASK_CONTEXT = DotName.createSimple(TaskContext.class);
    private static final DotName ARC_RUN_EVENT = DotName.createSimple(ArcRunEvent.class);
    private static final DotName SINGLETON = DotName.createSimple(Singleton.class);

    /** Annotated methods discovered and validated at build time. */
    record Handlers(Map<String, String> tasks, Map<String, String> events, Set<String> beanClasses,
            Set<String> bodyTypes) {
    }

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE);
    }

    @BuildStep
    AdditionalBeanBuildItem beans() {
        return AdditionalBeanBuildItem.builder()
                .addBeanClasses(ArcRunProducers.class, ArcRunRoutes.class)
                .setUnremovable()
                .build();
    }

    @BuildStep
    HealthBuildItem health(ArcRunBuildTimeConfig config) {
        return new HealthBuildItem(ArcRunReadinessCheck.class.getName(), config.health().enabled());
    }

    @BuildStep
    void tracing(Capabilities capabilities, BuildProducer<AdditionalBeanBuildItem> beans) {
        if (capabilities.isPresent(Capability.OPENTELEMETRY_TRACER)) {
            beans.produce(AdditionalBeanBuildItem.unremovableOf(ArcRunTraceContextCustomizer.class));
        }
    }

    @BuildStep
    @Record(ExecutionTime.STATIC_INIT)
    void handlers(CombinedIndexBuildItem index, ArcRunRecorder recorder,
            BuildProducer<AdditionalBeanBuildItem> beans,
            BuildProducer<UnremovableBeanBuildItem> unremovable,
            BuildProducer<ReflectiveClassBuildItem> reflection) {
        Handlers found = scan(index);
        if (!found.beanClasses().isEmpty()) {
            beans.produce(AdditionalBeanBuildItem.builder()
                    .addBeanClasses(found.beanClasses())
                    .setDefaultScope(SINGLETON)
                    .setUnremovable()
                    .build());
            unremovable.produce(UnremovableBeanBuildItem.beanClassNames(found.beanClasses()));
            reflection.produce(ReflectiveClassBuildItem.builder(found.beanClasses().toArray(String[]::new))
                    .methods().build());
        }
        if (!found.bodyTypes().isEmpty()) {
            reflection.produce(ReflectiveClassBuildItem.builder(found.bodyTypes().toArray(String[]::new))
                    .constructors().methods().fields().build());
        }
        List<String> tasks = new ArrayList<>();
        found.tasks().forEach((kind, target) -> tasks.add(kind + "\t" + target));
        List<String> events = new ArrayList<>();
        found.events().forEach((name, target) -> events.add(name + "\t" + target));
        recorder.register(tasks, events);
    }

    static Handlers scan(CombinedIndexBuildItem index) {
        Map<String, String> tasks = new LinkedHashMap<>();
        Map<String, String> events = new LinkedHashMap<>();
        Set<String> beanClasses = new LinkedHashSet<>();
        Set<String> bodyTypes = new LinkedHashSet<>();
        List<String> errors = new ArrayList<>();

        for (AnnotationInstance a : index.getIndex().getAnnotations(TASK)) {
            MethodInfo m = method(a, errors);
            if (m == null) {
                continue;
            }
            String kind = a.value().asString();
            List<Type> params = m.parameterTypes();
            boolean ctxFirst = !params.isEmpty() && params.get(0).name().equals(TASK_CONTEXT);
            boolean valid = switch (params.size()) {
                case 1 -> true;
                case 2 -> ctxFirst && !params.get(1).name().equals(TASK_CONTEXT);
                default -> false;
            };
            if (!valid) {
                errors.add(describe(m) + ": @ArcRunTask methods take (TaskContext), (TaskContext, T body) or (T body)");
                continue;
            }
            if (kind.isBlank()) {
                errors.add(describe(m) + ": @ArcRunTask kind is blank");
                continue;
            }
            String previous = tasks.putIfAbsent(kind, m.declaringClass().name() + "\t" + m.name());
            if (previous != null) {
                errors.add("duplicate @ArcRunTask(\"" + kind + "\"): " + describe(m) + " and "
                        + previous.replace('\t', '#'));
                continue;
            }
            beanClasses.add(m.declaringClass().name().toString());
            for (Type p : params) {
                if (!p.name().equals(TASK_CONTEXT) && p.kind() == Type.Kind.CLASS) {
                    bodyTypes.add(p.name().toString());
                }
            }
        }

        for (AnnotationInstance a : index.getIndex().getAnnotations(EVENT)) {
            MethodInfo m = method(a, errors);
            if (m == null) {
                continue;
            }
            String name = a.value().asString();
            if (m.parametersCount() != 1 || !m.parameterType(0).name().equals(ARC_RUN_EVENT)) {
                errors.add(describe(m) + ": @OnArcRunEvent methods take a single ArcRunEvent parameter");
                continue;
            }
            String previous = events.putIfAbsent(name, m.declaringClass().name() + "\t" + m.name());
            if (previous != null) {
                errors.add("duplicate @OnArcRunEvent(\"" + name + "\"): " + describe(m) + " and "
                        + previous.replace('\t', '#'));
                continue;
            }
            beanClasses.add(m.declaringClass().name().toString());
        }

        if (!errors.isEmpty()) {
            throw new IllegalStateException("Invalid ArcRun handlers:\n - " + String.join("\n - ", errors));
        }
        return new Handlers(tasks, events, beanClasses, bodyTypes);
    }

    private static MethodInfo method(AnnotationInstance a, List<String> errors) {
        if (a.target().kind() != AnnotationTarget.Kind.METHOD) {
            return null;
        }
        MethodInfo m = a.target().asMethod();
        if (Modifier.isStatic(m.flags()) || Modifier.isPrivate(m.flags())) {
            errors.add(describe(m) + ": ArcRun handler methods must be non-static and non-private");
            return null;
        }
        return m;
    }

    private static String describe(MethodInfo m) {
        return m.declaringClass().name() + "#" + m.name();
    }
}
