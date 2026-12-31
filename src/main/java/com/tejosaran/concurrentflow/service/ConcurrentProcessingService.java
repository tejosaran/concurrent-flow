package com.tejosaran.concurrentflow.service;

import com.tejosaran.concurrentflow.dto.ChunkResult;
import com.tejosaran.concurrentflow.dto.JobProgressResponse;
import com.tejosaran.concurrentflow.entity.ProcessingJob;
import com.tejosaran.concurrentflow.enums.JobStatus;
import com.tejosaran.concurrentflow.repository.ProcessingJobRepository;
import com.tejosaran.concurrentflow.repository.TransactionRecordRepository;
import com.tejosaran.concurrentflow.repository.ProcessingErrorRepository;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

@Service
@Slf4j
public class ConcurrentProcessingService {

    private final ProcessingJobRepository jobRepository;
    private final CsvChunkProducer csvChunkProducer;
    private final ChunkWorkerService chunkWorkerService;
    private final ExecutorService chunkExecutor;
    private final TransactionRecordRepository transactionRepository;
    private final ProcessingErrorRepository errorRepository;

    public ConcurrentProcessingService(
            ProcessingJobRepository jobRepository,
            CsvChunkProducer csvChunkProducer,
            ChunkWorkerService chunkWorkerService,
            @Qualifier("chunkExecutor") ExecutorService chunkExecutor,
            TransactionRecordRepository transactionRepository,
            ProcessingErrorRepository errorRepository) {

        this.jobRepository = jobRepository;
        this.csvChunkProducer = csvChunkProducer;
        this.chunkWorkerService = chunkWorkerService;
        this.chunkExecutor = chunkExecutor;
        this.transactionRepository = transactionRepository;
        this.errorRepository = errorRepository;
    }

    public JobProgressResponse processFile(Long jobId) {

        ProcessingJob existingJob = findJob(jobId);

        if (existingJob.getFilePath() == null) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Job has no stored file");
        }

        int claimed = jobRepository.claimJob(
                jobId,
                JobStatus.PENDING,
                JobStatus.PROCESSING,
                LocalDateTime.now());

        if (claimed == 0) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "Job is not in PENDING status");
        }

        ProcessingJob job = findJob(jobId);

        long startTime = System.nanoTime();

        List<Future<ChunkResult>> futures = new ArrayList<>();

        long totalRecords = 0;
        long successful = 0;
        long failed = 0;

        boolean processingFailed = false;
        boolean interrupted = false;

        try {

            totalRecords = csvChunkProducer.produceChunks(
                    job,
                    chunkData -> {

                        Future<ChunkResult> future = chunkExecutor.submit(
                                () -> chunkWorkerService
                                        .processChunk(chunkData));

                        futures.add(future);
                    });

        } catch (Exception e) {

            processingFailed = true;

            log.error("Chunk production failed for job {}",
                    jobId, e);
        }

        for (Future<ChunkResult> future : futures) {

            boolean finished = false;

            while (!finished) {

                try {

                    ChunkResult result = future.get();

                    successful += result.successfulRecords();
                    failed += result.failedRecords();

                    finished = true;

                } catch (InterruptedException e) {

                    interrupted = true;

                    log.warn("Orchestrator interrupted while waiting for job {}", jobId);

                } catch (ExecutionException | CancellationException e) {

                    processingFailed = true;
                    finished = true;

                    log.error("Chunk execution failed", e);
                } finally {
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        }

        if (processingFailed) {

            successful = transactionRepository.countByJob_Id(jobId);
            failed = errorRepository.countByJob_Id(jobId);

            job.setStatus(JobStatus.FAILED);

        } else if (failed > 0) {

            job.setStatus(JobStatus.COMPLETED_WITH_ERRORS);

        } else {

            job.setStatus(JobStatus.COMPLETED);
        }

        job.setTotalRecords(totalRecords);
        job.setProcessedRecords(successful + failed);
        job.setSuccessfulRecords(successful);
        job.setFailedRecords(failed);
        job.setCompletedAt(LocalDateTime.now());

        long processingTime = TimeUnit.NANOSECONDS.toMillis(
                System.nanoTime() - startTime);

        job.setProcessingTimeMs(processingTime);

        try {

            ProcessingJob savedJob = jobRepository.save(job);

            return buildResponse(savedJob);

        } finally {

            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private ProcessingJob findJob(Long jobId) {

        return jobRepository.findById(jobId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND,
                        "Job not found"));
    }

    private JobProgressResponse buildResponse(ProcessingJob job) {

        return JobProgressResponse.builder()
                .jobId(job.getId())
                .fileName(job.getFileName())
                .status(job.getStatus())
                .totalRecords(job.getTotalRecords())
                .processedRecords(job.getProcessedRecords())
                .successfulRecords(job.getSuccessfulRecords())
                .failedRecords(job.getFailedRecords())
                .processingTimeMs(job.getProcessingTimeMs())
                .build();
    }
}