package com.tejosaran.concurrentflow.controller;

import com.tejosaran.concurrentflow.dto.JobProgressResponse;
import com.tejosaran.concurrentflow.dto.JobResponse;
import com.tejosaran.concurrentflow.service.ConcurrentProcessingService;
import com.tejosaran.concurrentflow.service.CsvProcessingService;
import com.tejosaran.concurrentflow.service.ProcessingJobService;

import lombok.RequiredArgsConstructor;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

@RestController
@RequestMapping("/api/jobs")
@RequiredArgsConstructor
public class ProcessingJobController {

    private final ProcessingJobService jobService;

    private final CsvProcessingService csvProcessingService;

    private final ConcurrentProcessingService concurrentProcessingService;

    @PostMapping(value = "/upload", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<JobResponse> uploadFile(
            @RequestParam("file") MultipartFile file) {

        JobResponse response = jobService.uploadFile(file);

        return ResponseEntity
                .status(HttpStatus.CREATED)
                .body(response);
    }

    @PostMapping("/{jobId}/process")
    public ResponseEntity<JobProgressResponse> processFile(
            @PathVariable("jobId") Long jobId) {

        JobProgressResponse response = csvProcessingService.processFile(jobId);

        return ResponseEntity
                .status(HttpStatus.OK)
                .body(response);
    }

    @GetMapping("/{jobId}")
    public ResponseEntity<JobProgressResponse> getJobProgress(
            @PathVariable("jobId") Long jobId) {

        return ResponseEntity.ok(csvProcessingService.getJobProgress(jobId));
    }

    @PostMapping("/{jobId}/process-concurrent")
    public ResponseEntity<JobProgressResponse> processConcurrent(
            @PathVariable("jobId") Long jobId) {
        return ResponseEntity.ok(concurrentProcessingService.processFile(jobId));

    }

}