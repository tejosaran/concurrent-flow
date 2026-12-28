package com.tejosaran.concurrentflow.repository;

import com.tejosaran.concurrentflow.entity.ProcessingChunk;
import com.tejosaran.concurrentflow.enums.ChunkStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface ProcessingChunkRepository
        extends JpaRepository<ProcessingChunk, Long> {

    List<ProcessingChunk> findByJob_Id(Long jobId);

    List<ProcessingChunk> findByJob_IdAndStatus(
            Long jobId, ChunkStatus status);
}