package com.tejosaran.concurrentflow.entity;

import com.tejosaran.concurrentflow.enums.ChunkStatus;
import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "processing_chunks", uniqueConstraints = {
        @UniqueConstraint(columnNames = { "job_id", "chunk_number" })
})
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ProcessingChunk {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "job_id", nullable = false)
    private ProcessingJob job;

    @Column(name = "chunk_number", nullable = false)
    private int chunkNumber;

    private long startRecord;

    private long endRecord;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    @Builder.Default
    private ChunkStatus status = ChunkStatus.PENDING;

    private long processedRecords;

    private long successfulRecords;

    private long failedRecords;

    private int retryCount;

    private LocalDateTime createdAt;

    private LocalDateTime startedAt;

    private LocalDateTime completedAt;

    @PrePersist
    public void prePersist() {
        createdAt = LocalDateTime.now();
    }
}