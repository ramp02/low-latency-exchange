package com.lowlatency.exchange.journal;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** Naming and discovery of journal segment files: journal-000000.log, journal-000001.log, ... */
public final class JournalFiles {
    private static final Pattern SEGMENT = Pattern.compile("journal-(\\d{6})\\.log");

    private JournalFiles() {
    }

    public static Path segment(Path directory, int index) {
        return directory.resolve("journal-%06d.log".formatted(index));
    }

    /** Segment files in the directory, oldest first. Empty if the directory does not exist. */
    public static List<Path> segments(Path directory) throws IOException {
        if (!Files.isDirectory(directory)) {
            return List.of();
        }
        try (Stream<Path> files = Files.list(directory)) {
            return files.filter(p -> SEGMENT.matcher(p.getFileName().toString()).matches())
                    .sorted()
                    .toList();
        }
    }

    public static int indexOf(Path segment) {
        Matcher matcher = SEGMENT.matcher(segment.getFileName().toString());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("not a journal segment: " + segment);
        }
        return Integer.parseInt(matcher.group(1));
    }
}
