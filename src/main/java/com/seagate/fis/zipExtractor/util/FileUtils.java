package com.seagate.fis.zipExtractor.util;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Checks whether directories exist on the local filesystem.
 *
 * <p>Supports direct paths and subdirectory names resolved against an
 * explicit parent or the current working directory.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public final class FileUtils {

    private FileUtils() {
        // Prevent instantiation
    }

    /**
     * Checks whether a directory exists.
     *
     * @param directoryPath Full or relative directory path.
     * @return true if the directory exists; otherwise false.
     */
    public static boolean directoryExists(String directoryPath) {
        if (directoryPath == null || directoryPath.trim().isEmpty()) {
            return false;
        }

        return Files.isDirectory(Paths.get(directoryPath));
    }


    /**
     * Checks if a directory exists relative to the current working directory.
     *
     * @param subDirectoryName Directory name to check.
     * @return true if the directory exists.
     */
    public static boolean subDirectoryExists(String subDirectoryName) {
        if (subDirectoryName == null || subDirectoryName.trim().isEmpty()) {
            return false;
        }

        Path dir = Paths.get(subDirectoryName);

        return Files.isDirectory(dir);
    }

    public static boolean subDirectoryExists(String parentPath,
                                             String subDirectoryName) {

        if (parentPath == null || parentPath.trim().isEmpty()) {
            return false;
        }

        if (subDirectoryName == null || subDirectoryName.trim().isEmpty()) {
            return false;
        }

        Path dir = Paths.get(parentPath, subDirectoryName);

        return Files.isDirectory(dir);
    }
}
