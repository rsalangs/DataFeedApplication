package com.seagate.fis.zipExtractor.zip;

import com.seagate.fis.zipExtractor.registry.UnloadAlwaysRegistry;

import java.io.*;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

/**
 * Locates and opens inner ZIP entries in a results archive.
 *
 * <p>The ZIP processing service uses its inclusion check to match entry
 * names without the ZIP extension against the unload-always registry.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class OuterZipProcessor {
    public static List<String> extractInnerZipNames(Path outerZipPath) throws IOException {
        List<String> innerZipNames = new ArrayList<>();
        try (ZipInputStream zis = new ZipInputStream(Files.newInputStream(outerZipPath))) {
            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
//                if (entry.getName().toLowerCase().endsWith(".zip")) {
//                    innerZipNames.add(entry.getName());
//                }
                if (isIncludedInnerZip(entry.getName())) {
                    innerZipNames.add(entry.getName());
                }

            }
        }
        return innerZipNames;
    }

    public static boolean isIncludedInnerZip(String entryName) {
        return entryName != null
                && entryName.toLowerCase(Locale.ROOT).endsWith(".zip")
                && UnloadAlwaysRegistry.shouldInclude(entryName.substring(0, entryName.lastIndexOf('.')));
    }

    public static InputStream getInnerZipStream(Path outerZipPath, String innerZipName) throws IOException {
        ZipInputStream zis = new ZipInputStream(Files.newInputStream(outerZipPath));
        ZipEntry entry;
        while ((entry = zis.getNextEntry()) != null) {
            if (entry.getName().equals(innerZipName)) {
                return zis;
            }
        }
        throw new FileNotFoundException("Inner ZIP not found: " + innerZipName);
    }

//    public static Path downloadOuterZip(String host, String path, String fileName) throws IOException {
//        String fileUrl = host + path + "/" + fileName;
//        Path tempFile = Files.createTempFile("outerZip", ".zip");
//        try (InputStream in = new URL(fileUrl).openStream()) {
//            Files.copy(in, tempFile, StandardCopyOption.REPLACE_EXISTING);
//        }
//        return tempFile;
//    }

    public static Path downloadFromLocalMount(String host, String path, String fileName) throws IOException {
        // Construct the file path
        Path filePath = Paths.get(host, path, fileName);

        // Verify if the file exists
        if (!Files.exists(filePath)) {
            throw new FileNotFoundException("File not found on local mount: " + filePath);
        }

        // Copy the file to a temporary location
        Path tempFile = Files.createTempFile("outerZip", ".zip");
        Files.copy(filePath, tempFile, StandardCopyOption.REPLACE_EXISTING);

        return tempFile;
    }

}

