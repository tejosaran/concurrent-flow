package com.tejosaran.concurrentflow.repository;

import com.tejosaran.concurrentflow.entity.ProcessingJob;
import com.tejosaran.concurrentflow.enums.JobStatus;

import java.time.LocalDateTime;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

public interface ProcessingJobRepository
        extends JpaRepository<ProcessingJob, Long> {

    @Transactional
    @Modifying
    @Query("""
            UPDATE ProcessingJob j
                SET j.status=:newStatus,
                 j.startedAt=:startedAt
                 where j.id=:jobId
                 AND j.status=:expectedStatus
            """)
    int claimJob(
            @Param("jobId") Long jobId,
            @Param("expectedStatus") JobStatus expectedStatus,
            @Param("newStatus") JobStatus newStatus,
            @Param("startedAt") LocalDateTime startedAt);

}