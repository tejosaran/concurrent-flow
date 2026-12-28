package com.tejosaran.concurrentflow.dto;

import com.tejosaran.concurrentflow.enums.JobStatus;
import lombok.*;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class JobResponse {

    private Long jobId;

    private String fileName;

    private JobStatus status;

    private String message;
}