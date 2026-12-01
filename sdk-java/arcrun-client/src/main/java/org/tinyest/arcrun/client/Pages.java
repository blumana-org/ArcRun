package org.tinyest.arcrun.client;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.tinyest.arcrun.client.model.PageRequest;

/** Lazily walks every page of a listing until the server returns an empty page. */
final class Pages {

    private Pages() {
    }

    static <T> Stream<T> stream(int pageSize, Function<PageRequest, List<T>> fetch) {
        Iterator<T> iterator = new Iterator<>() {
            private PageRequest next = PageRequest.first(pageSize);
            private Iterator<T> current = List.<T>of().iterator();
            private boolean exhausted;

            @Override
            public boolean hasNext() {
                while (!current.hasNext() && !exhausted) {
                    List<T> page = fetch.apply(next);
                    // The server clamps the size, so only an empty page proves the end.
                    exhausted = page.isEmpty();
                    current = page.iterator();
                    next = next.next();
                }
                return current.hasNext();
            }

            @Override
            public T next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return current.next();
            }
        };
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED), false);
    }
}
