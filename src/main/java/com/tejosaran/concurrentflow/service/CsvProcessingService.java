package com.tejosaran.concurrentflow.service;

import com.opencsv.CSVReader;

import com.tejosaran.concurrentflow.dto.JobProgressResponse;
import com.tejosaran.concurrentflow.entity.ProcessingJob;
import com.tejosaran.concurrentflow.entity.ProcessingError;
import com.tejosaran.concurrentflow.entity.TransactionRecord;
import com.tejosaran.concurrentflow.enums.JobStatus;

import com.tejosaran.concurrentflow.repository.ProcessingJobRepository;
import com.tejosaran.concurrentflow.repository.TransactionRecordRepository;
import com.tejosaran.concurrentflow.repository.ProcessingErrorRepository;

import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
public class CsvProcessingService {

        private final ProcessingJobRepository jobRepository;

        private final TransactionRecordRepository transactionRepository;

        private final ProcessingErrorRepository errorRepository;

        private final TransactionValidationService validationService;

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

                long total = 0;
                long successful = 0;
                long failed = 0;

                try (CSVReader reader = new CSVReader(
                                Files.newBufferedReader(
                                                Path.of(job.getFilePath())))) {

                        String[] header = reader.readNext();

                        String[] expectedHeader = {
                                        "transactionId",
                                        "accountId",
                                        "type",
                                        "amount"
                        };

                        if (!Arrays.equals(header, expectedHeader)) {

                                throw new IllegalArgumentException(
                                                "Invalid CSV header");
                        }

                        String[] row;

                        while ((row = reader.readNext()) != null) {

                                total++;

                                TransactionRecord transaction;

                                try {

                                        transaction = validationService.validateAndBuild(
                                                        row, job, total);

                                        boolean duplicate = transactionRepository
                                                        .existsByJob_IdAndTransactionId(
                                                                        jobId,
                                                                        transaction.getTransactionId());

                                        if (duplicate) {

                                                throw new IllegalArgumentException(
                                                                "Duplicate transaction ID");
                                        }

                                } catch (IllegalArgumentException e) {

                                        ProcessingError error = ProcessingError.builder()
                                                        .job(job)
                                                        .recordNumber(total)
                                                        .transactionId(
                                                                        row.length > 0
                                                                                        ? row[0]
                                                                                        : null)
                                                        .errorType("VALIDATION_ERROR")
                                                        .errorMessage(e.getMessage())
                                                        .rawRecord(Arrays.toString(row))
                                                        .retryable(false)
                                                        .build();

                                        errorRepository.save(error);

                                        failed++;

                                        continue;
                                }

                                transactionRepository.save(transaction);

                                successful++;
                        }

                        if (failed > 0) {

                                job.setStatus(
                                                JobStatus.COMPLETED_WITH_ERRORS);

                        } else {

                                job.setStatus(JobStatus.COMPLETED);
                        }

                } catch (Exception e) {

                        job.setStatus(JobStatus.FAILED);

                        errorRepository.save(
                                        ProcessingError.builder()
                                                        .job(job)
                                                        .errorType("PROCESSING_ERROR")
                                                        .errorMessage(e.getMessage() == null
                                                                        ? "File processing failed"
                                                                        : e.getMessage())
                                                        .retryable(false)
                                                        .build());
                }

                job.setTotalRecords(total);

                job.setProcessedRecords(successful + failed);

                job.setSuccessfulRecords(successful);

                job.setFailedRecords(failed);

                job.setCompletedAt(LocalDateTime.now());

                long executionTime = TimeUnit.NANOSECONDS.toMillis(
                                System.nanoTime() - startTime);

                job.setProcessingTimeMs(executionTime);

                ProcessingJob savedJob = jobRepository.save(job);

                return buildResponse(savedJob);
        }

        public JobProgressResponse getJobProgress(Long jobId) {

                return buildResponse(findJob(jobId));
        }

        private ProcessingJob findJob(Long jobId) {

                return jobRepository.findById(jobId)
                                .orElseThrow(() -> new ResponseStatusException(
                                                HttpStatus.NOT_FOUND,
                                                "Job not found"));
        }

        private JobProgressResponse buildResponse(
                        ProcessingJob job) {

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