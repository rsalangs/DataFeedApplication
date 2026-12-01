package com.seagate.fis.zipExtractor.app;

import com.fasterxml.jackson.databind.node.ArrayNode;

import java.io.File;
import java.io.IOException;
import com.seagate.fis.zipExtractor.util.SimpleNestedZipExtractor;

/**
 * Prints test-state data extracted from a local results ZIP.
 *
 * <p>The standalone entry point uses a fixed input path and prints the
 * extracted state and sequence rows as JSON for local inspection.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class ZipProcessorApp {

    public static void main(String[] args) {
        File outerZip = new File("C:\\ResultsFiles\\K31009TM.5a16211758.ZIP");

        if (!outerZip.exists() || !outerZip.canRead()) {
            System.err.println("The specified ZIP file does not exist or cannot be read.");
            return;
        }

        try {
            ArrayNode result = SimpleNestedZipExtractor.extractStateAndSeq(outerZip);

            System.out.println("Extracted Data:");
            System.out.println(result.toPrettyString());
        } catch (IOException e) {
            System.err.println("An error occurred while processing the ZIP file: " + e.getMessage());
            e.printStackTrace();
        }
    }
}

