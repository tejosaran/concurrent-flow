package com.tejosaran.concurrentflow.service;

import com.tejosaran.concurrentflow.dto.JobResponse;
import com.tejosaran.concurrentflow.entity.ProcessingJob;
import com.tejosaran.concurrentflow.enums.JobStatus;
import com.tejosaran.concurrentflow.repository.ProcessingJobRepository;

import lombok.RequiredArgsConstructor;

import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;

import java.util.Locale;
import java.io.IOException;

@Service
@RequiredArgsConstructor
public class ProcessingJobService {

    private final ProcessingJobRepository jobRepository;

    private final FileStorageService fileStorageService;

    public JobResponse uploadFile(MultipartFile file) {

        if (file.isEmpty()) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "File cannot be empty");
        }

        String fileName = file.getOriginalFilename();

        if (fileName == null ||
                !fileName.toLowerCase(Locale.ROOT).endsWith(".csv")) {

            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Only CSV files are allowed");
        }

        // Store the actual CSV file
        String filePath;

        try {

            filePath = fileStorageService.storeFile(file);

        } catch (IOException e) {

            throw new ResponseStatusException(
                    HttpStatus.INTERNAL_SERVER_ERROR,
                    "Failed to store uploaded file",
                    e);
        }

        ProcessingJob job = ProcessingJob.builder()
                .fileName(fileName)
                .fileSize(file.getSize())
                .filePath(filePath)
                .status(JobStatus.PENDING)
                .build();

        ProcessingJob savedJob = jobRepository.save(job);

        return JobResponse.builder()
                .jobId(savedJob.getId())
                .fileName(savedJob.getFileName())
                .status(savedJob.getStatus())
                .message("Job created successfully")
                .build();
    }
}