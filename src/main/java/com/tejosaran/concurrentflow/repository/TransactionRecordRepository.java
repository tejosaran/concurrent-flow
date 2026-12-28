package com.tejosaran.concurrentflow.repository;

import com.tejosaran.concurrentflow.entity.TransactionRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface TransactionRecordRepository
        extends JpaRepository<TransactionRecord, Long> {

    List<TransactionRecord> findByJob_Id(Long jobId);

    boolean existsByJob_IdAndTransactionId(
            Long jobId, String transactionId);

    long countByJob_Id(Long jobId);
}