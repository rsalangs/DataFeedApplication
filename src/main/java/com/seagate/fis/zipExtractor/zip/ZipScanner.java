package com.seagate.fis.zipExtractor.zip;

import java.io.IOException;
import java.nio.file.*;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;


/**
 * Searches a directory tree for a ZIP with the requested filename.
 *
 * <p>Matches the supplied filename exactly and requires the lowercase
 * {@code .zip} suffix.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class ZipScanner {

    public static List<Path> findMatchingZips(Path rootDir, String serial,
                                             String tseq, String fileName) throws IOException {
        try (Stream<Path> stream = Files.walk(rootDir)) {
            return stream
                    .filter(p -> p.toString().endsWith(".zip"))
                    .filter(p -> p.getFileName().toString().equals(fileName)
//                        && p.getFileName().toString().contains(serial)
//                        && p.getFileName().toString().contains(tseq)
                    )
                    .collect(Collectors.toList());
        }
    }
}

