package com.tejosaran.concurrentflow.service;

import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

@Service
public class FileStorageService {

    @Value("${app.file.upload-dir}")
    private String uploadDir;

    public String storeFile(MultipartFile file) throws IOException {

        Path directory = Path.of(uploadDir)
                .toAbsolutePath()
                .normalize();

        Files.createDirectories(directory);

        String fileName = UUID.randomUUID()
                + file.getOriginalFilename().substring(file.getOriginalFilename().lastIndexOf(".")) + ".csv";

        Path filePath = directory.resolve(fileName);

        try (InputStream inputStream = file.getInputStream()) {

            Files.copy(inputStream, filePath);
        }

        return filePath.toString();
    }
}