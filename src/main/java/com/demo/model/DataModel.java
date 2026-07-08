package com.demo.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Map;

public class DataModel {

    @JsonProperty("id")
    private String id;

    @JsonProperty("event_type")
    private String eventType;

    @JsonProperty("data")
    private Map<String, Object> data;

    @JsonProperty("timestamp")
    private long timestamp;

    @JsonProperty("source")
    private String source;

    public DataModel() {
        this.timestamp = Instant.now().toEpochMilli();
        this.source = "kafka-producer";
    }

    public DataModel(String id, String eventType, Map<String, Object> data) {
        this();
        this.id = id;
        this.eventType = eventType;
        this.data = data;
    }

    // Getters and Setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }

    public Map<String, Object> getData() { return data; }
    public void setData(Map<String, Object> data) { this.data = data; }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }

    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }

    @Override
    public String toString() {
        return "DataModel{" +
                "id='" + id + '\'' +
                ", eventType='" + eventType + '\'' +
                ", timestamp=" + timestamp +
                ", source='" + source + '\'' +
                '}';
    }
}
