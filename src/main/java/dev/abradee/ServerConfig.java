package dev.abradee;

import org.yaml.snakeyaml.Yaml;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Map;

public class ServerConfig {
    private int tcpPort = 27015;
    private int udpPort = 27016;
    private int maxConnections = 8;
    private int mapSelectionID = 1;

    @SuppressWarnings("unchecked")
    public static ServerConfig load(String filePath) {
        ServerConfig config = new ServerConfig();
        Yaml yaml = new Yaml();

        try (InputStream in = Files.newInputStream(Paths.get(filePath))) {
            Map<String, Object> root = yaml.load(in);
            if (root != null && root.get("server") instanceof Map) {
                Map<String, Object> server = (Map<String, Object>) root.get("server");
                config.tcpPort = ((Number) server.getOrDefault("tcp-port", 27015)).intValue();
                config.udpPort = ((Number) server.getOrDefault("udp-port", 27016)).intValue();
                config.maxConnections = ((Number) server.getOrDefault("max-connections", 8)).intValue();
                config.mapSelectionID = ((Number) server.getOrDefault("map-selection-id", 1)).intValue();
            }
        } catch (Exception e) {
            System.err.println("Could not load " + filePath + ", using defaults: " + e.getMessage());
        }

        return config;
    }

    public int getTcpPort() { return tcpPort; }
    public int getUdpPort() { return udpPort; }
    public int getMaxConnections() { return maxConnections; }
}