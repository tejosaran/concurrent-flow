package com.tejosaran.concurrentflow.dto;

public record ChunkResult(
                Long chunkId,
                int chunkNumber,
                long processedRecords,
                long successfulRecords,
                long failedRecords,
                long processingTimeMs) {
}