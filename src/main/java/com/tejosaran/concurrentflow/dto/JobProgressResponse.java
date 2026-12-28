package com.tejosaran.concurrentflow.dto;

import com.tejosaran.concurrentflow.enums.JobStatus;
import lombok.*;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class JobProgressResponse {

    private Long jobId;

    private String fileName;

    private JobStatus status;

    private long totalRecords;

    private long processedRecords;

    private long successfulRecords;

    private long failedRecords;

    private Long processingTimeMs;
}