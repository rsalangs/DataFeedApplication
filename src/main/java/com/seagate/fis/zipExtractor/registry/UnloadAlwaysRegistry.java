package com.seagate.fis.zipExtractor.registry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.*;
import java.util.concurrent.ConcurrentHashMap;

import java.io.*;

/**
 * Keeps the names used to select inner ZIPs for Kafka publishing.
 *
 * <p>Loads names from the database's {@code unload_always} table and
 * a supplemental file, or directly from the file at startup.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class UnloadAlwaysRegistry {
    private static final Logger logger = LoggerFactory.getLogger(UnloadAlwaysRegistry.class);
    private static final ConcurrentHashMap<String, Boolean> tableNameMap = new ConcurrentHashMap<>();

    public static void loadFromDatabase(String jdbcUrl, String user, String password) {
        logger.info("Loading unload_always table into memory...");

        String query = "SELECT table_name FROM unload_always";

        try (Connection conn = DriverManager.getConnection(jdbcUrl, user, password);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(query)) {

            while (rs.next()) {
                String tableName = rs.getString("table_name");
                if (tableName != null && !tableName.isEmpty()) {
                    tableNameMap.put(tableName.trim(), true);
                }
            }

            logger.info("Loaded {} table names into UnloadAlwaysRegistry", tableNameMap.size());

//            Path supplementList = Paths.get(ServiceRegistry.getUnloadAlwaysSupplementListPath());
//            loadFromFile(supplementList.toString());
//            logger.info("Loaded {} Supplemental tables names into UnloadAlwaysRegistry", tableNameMap.size());

            String supplementListPath = ServiceRegistry.getUnloadAlwaysSupplementListPath();
            if (supplementListPath != null && !supplementListPath.isEmpty()) {
                Path supplementList = Paths.get(supplementListPath);
                loadFromFile(supplementList.toString());
                logger.info("Loaded {} Supplemental tables names into UnloadAlwaysRegistry", tableNameMap.size());
            } else {
                logger.warn("Supplement list path is not configured. Skipping supplemental table loading.");
            }
        } catch (SQLException e) {
            logger.error("Failed to load unload_always table", e);
        }
    }

    public static void loadFromFile(String filePath) {
        logger.info("Loading table names from file: {}", filePath);

        try (BufferedReader reader = new BufferedReader(new FileReader(filePath))) {
            String line;
            while ((line = reader.readLine()) != null) {
                String tableName = line.trim();
                if (!tableName.isEmpty()) {
                    tableNameMap.put(tableName, true);
                }
            }

            logger.info("Loaded {} table names from file into UnloadAlwaysRegistry", tableNameMap.size());
        } catch (IOException e) {
            logger.error("Failed to load table names from file", e);
        }
    }

    public static boolean shouldInclude(String name) {
        return tableNameMap.containsKey(name);
    }
}

