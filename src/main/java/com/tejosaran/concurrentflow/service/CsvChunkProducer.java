package com.tejosaran.concurrentflow.service;

import com.opencsv.CSVReader;
import com.opencsv.exceptions.CsvValidationException;
import com.tejosaran.concurrentflow.dto.ChunkData;
import com.tejosaran.concurrentflow.dto.CsvRecord;
import com.tejosaran.concurrentflow.entity.ProcessingChunk;
import com.tejosaran.concurrentflow.entity.ProcessingJob;
import com.tejosaran.concurrentflow.enums.ChunkStatus;
import com.tejosaran.concurrentflow.repository.ProcessingChunkRepository;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

@Service
@RequiredArgsConstructor
public class CsvChunkProducer {

        private final ProcessingChunkRepository chunkRepository;

        @Value("${app.processing.chunk-size}")
        private int chunkSize;

        public long produceChunks(
                        ProcessingJob job,
                        Consumer<ChunkData> chunkConsumer) throws IOException, CsvValidationException {

                if (chunkSize <= 0) {
                        throw new IllegalStateException(
                                        "Chunk size must be greater than zero");
                }

                long recordNumber = 0;
                int chunkNumber = 1;

                List<CsvRecord> records = new ArrayList<>(chunkSize);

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

                                recordNumber++;

                                records.add(
                                                new CsvRecord(recordNumber, row));

                                if (records.size() == chunkSize) {

                                        ChunkData chunkData = createChunk(
                                                        job,
                                                        chunkNumber,
                                                        records);

                                        chunkConsumer.accept(chunkData);

                                        chunkNumber++;

                                        records = new ArrayList<>(chunkSize);
                                }
                        }

                        // Process remaining records
                        if (!records.isEmpty()) {

                                ChunkData chunkData = createChunk(
                                                job,
                                                chunkNumber,
                                                records);

                                chunkConsumer.accept(chunkData);
                        }
                }

                return recordNumber;
        }

        private ChunkData createChunk(
                        ProcessingJob job,
                        int chunkNumber,
                        List<CsvRecord> records) {

                ProcessingChunk chunk = ProcessingChunk.builder()
                                .job(job)
                                .chunkNumber(chunkNumber)
                                .startRecord(records.getFirst().recordNumber())
                                .endRecord(records.getLast().recordNumber())
                                .status(ChunkStatus.PENDING)
                                .build();

                ProcessingChunk savedChunk = chunkRepository.save(chunk);

                return new ChunkData(
                                job.getId(),
                                savedChunk.getId(),
                                chunkNumber,
                                records);
        }
}