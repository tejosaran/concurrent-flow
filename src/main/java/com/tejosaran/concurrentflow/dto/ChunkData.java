package com.tejosaran.concurrentflow.dto;

import java.util.List;

public record ChunkData(
        Long jobId,
        Long chunkId,
        int chunkNumber,
        List<CsvRecord> records) {
    public ChunkData {
        records = List.copyOf(records);
    }
}