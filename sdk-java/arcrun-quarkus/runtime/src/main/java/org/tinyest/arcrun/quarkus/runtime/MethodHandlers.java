package org.tinyest.arcrun.quarkus.runtime;

import io.quarkus.arc.Arc;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.util.Arrays;
import org.tinyest.arcrun.quarkus.ArcRunTask;
import org.tinyest.arcrun.quarkus.OnArcRunEvent;
import org.tinyest.arcrun.worker.ArcRunEvent;
import org.tinyest.arcrun.worker.EventListener;
import org.tinyest.arcrun.worker.TaskContext;
import org.tinyest.arcrun.worker.TaskHandler;
import tools.jackson.databind.JavaType;

/** Adapts annotated bean methods to worker-core handlers. Signatures are validated at build time. */
final class MethodHandlers {

    private MethodHandlers() {
    }

    static TaskHandler task(String kind, String className, String methodName) {
        Method method = find(className, methodName, m -> {
            ArcRunTask a = m.getAnnotation(ArcRunTask.class);
            return a != null && a.value().equals(kind);
        });
        Class<?>[] params = method.getParameterTypes();
        Type[] generic = method.getGenericParameterTypes();
        Object bean = Arc.container().instance(method.getDeclaringClass()).get();
        return ctx -> {
            Object[] args = new Object[params.length];
            for (int i = 0; i < params.length; i++) {
                if (params[i] == TaskContext.class) {
                    args[i] = ctx;
                } else {
                    args[i] = body(ctx, generic[i]);
                }
            }
            invoke(method, bean, args);
        };
    }

    static EventListener event(String name, String className, String methodName) {
        Method method = find(className, methodName, m -> {
            OnArcRunEvent a = m.getAnnotation(OnArcRunEvent.class);
            return a != null && a.value().equals(name) && m.getParameterCount() == 1
                    && m.getParameterTypes()[0] == ArcRunEvent.class;
        });
        Object bean = Arc.container().instance(method.getDeclaringClass()).get();
        return event -> invoke(method, bean, new Object[] {event});
    }

    private static Object body(TaskContext ctx, Type type) {
        if (ctx.body() == null || ctx.body().isMissingNode() || ctx.body().isNull()) {
            return null;
        }
        var mapper = ctx.client().jsonMapper();
        JavaType javaType = mapper.constructType(type);
        return mapper.convertValue(ctx.body(), javaType);
    }

    private static void invoke(Method method, Object bean, Object[] args) throws Exception {
        try {
            method.invoke(bean, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception ex) {
                throw ex;
            }
            if (cause instanceof Error err) {
                throw err;
            }
            throw e;
        }
    }

    private static Method find(String className, String methodName, java.util.function.Predicate<Method> match) {
        try {
            Class<?> type = Class.forName(className, false, Thread.currentThread().getContextClassLoader());
            Method method = Arrays.stream(type.getDeclaredMethods())
                    .filter(m -> m.getName().equals(methodName) && match.test(m))
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("handler " + className + "#" + methodName
                            + " not found"));
            method.setAccessible(true);
            return method;
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(e);
        }
    }
}
