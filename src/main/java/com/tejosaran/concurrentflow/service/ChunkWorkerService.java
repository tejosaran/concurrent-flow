package com.tejosaran.concurrentflow.service;

import com.tejosaran.concurrentflow.dto.ChunkData;
import com.tejosaran.concurrentflow.dto.ChunkResult;
import com.tejosaran.concurrentflow.dto.CsvRecord;
import com.tejosaran.concurrentflow.entity.ProcessingChunk;
import com.tejosaran.concurrentflow.entity.ProcessingJob;
import com.tejosaran.concurrentflow.entity.ProcessingError;
import com.tejosaran.concurrentflow.entity.TransactionRecord;
import com.tejosaran.concurrentflow.enums.ChunkStatus;
import com.tejosaran.concurrentflow.repository.ProcessingChunkRepository;
import com.tejosaran.concurrentflow.repository.ProcessingJobRepository;
import com.tejosaran.concurrentflow.repository.TransactionRecordRepository;
import com.tejosaran.concurrentflow.repository.ProcessingErrorRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
@Slf4j
public class ChunkWorkerService {

    private final ProcessingChunkRepository chunkRepository;
    private final ProcessingJobRepository jobRepository;
    private final TransactionRecordRepository transactionRepository;
    private final ProcessingErrorRepository errorRepository;
    private final TransactionValidationService validationService;

    public ChunkResult processChunk(ChunkData chunkData) {

        long startTime = System.nanoTime();

        long successful = 0;
        long failed = 0;

        ProcessingChunk chunk = chunkRepository
                .findById(chunkData.chunkId())
                .orElseThrow(() -> new IllegalStateException("Chunk not found"));

        ProcessingJob job = jobRepository
                .findById(chunkData.jobId())
                .orElseThrow(() -> new IllegalStateException("Job not found"));

        chunk.setStatus(ChunkStatus.PROCESSING);
        chunk.setStartedAt(LocalDateTime.now());

        chunkRepository.save(chunk);

        log.info("Processing chunk {} using thread {}",
                chunkData.chunkNumber(),
                Thread.currentThread().getName());

        try {

            for (CsvRecord csvRecord : chunkData.records()) {

                String[] row = csvRecord.values();

                TransactionRecord transaction;

                try {

                    transaction = validationService.validateAndBuild(
                            row,
                            job,
                            csvRecord.recordNumber());

                    boolean duplicate = transactionRepository
                            .existsByJob_IdAndTransactionId(
                                    job.getId(),
                                    transaction.getTransactionId());

                    if (duplicate) {
                        throw new IllegalArgumentException(
                                "Duplicate transaction ID");
                    }

                } catch (IllegalArgumentException e) {

                    ProcessingError error = ProcessingError.builder()
                            .job(job)
                            .chunk(chunk)
                            .recordNumber(csvRecord.recordNumber())
                            .transactionId(row.length > 0 ? row[0] : null)
                            .errorType("VALIDATION_ERROR")
                            .errorMessage(e.getMessage())
                            .rawRecord(Arrays.toString(row))
                            .retryable(false)
                            .build();

                    errorRepository.save(error);

                    failed++;
                    continue;
                }

                transaction.setChunk(chunk);

                transactionRepository.save(transaction);

                successful++;
            }

            chunk.setStatus(ChunkStatus.COMPLETED);

        } catch (RuntimeException e) {

            chunk.setStatus(ChunkStatus.FAILED);

            log.error("Chunk {} failed",
                    chunkData.chunkNumber(), e);

            throw e;

        } finally {

            chunk.setProcessedRecords(successful + failed);
            chunk.setSuccessfulRecords(successful);
            chunk.setFailedRecords(failed);
            chunk.setCompletedAt(LocalDateTime.now());

            chunkRepository.save(chunk);
        }

        long processingTime = TimeUnit.NANOSECONDS.toMillis(
                System.nanoTime() - startTime);

        log.info("Chunk {} completed in {} ms",
                chunkData.chunkNumber(),
                processingTime);

        return new ChunkResult(
                chunkData.chunkId(),
                chunkData.chunkNumber(),
                successful + failed,
                successful,
                failed,
                processingTime);
    }
}