package com.tejosaran.concurrentflow.repository;

import com.tejosaran.concurrentflow.entity.ProcessingError;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface ProcessingErrorRepository
        extends JpaRepository<ProcessingError, Long> {

    List<ProcessingError> findByJob_Id(Long jobId);

    List<ProcessingError> findByJob_IdAndRetryable(
            Long jobId, boolean retryable);

    long countByJob_Id(Long jobId);
}