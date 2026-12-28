package com.tejosaran.concurrentflow.service;

import com.tejosaran.concurrentflow.entity.ProcessingJob;
import com.tejosaran.concurrentflow.entity.TransactionRecord;
import com.tejosaran.concurrentflow.enums.TransactionType;

import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Locale;

@Service
public class TransactionValidationService {

    public TransactionRecord validateAndBuild(
            String[] row,
            ProcessingJob job,
            long recordNumber) {

        if (row.length != 4) {
            throw new IllegalArgumentException(
                    "Invalid number of columns");
        }

        String transactionId = row[0].trim();
        String accountId = row[1].trim();

        if (transactionId.isEmpty() ||
                transactionId.length() > 255) {
            throw new IllegalArgumentException(
                    "Invalid transaction ID");
        }

        if (accountId.isEmpty() ||
                accountId.length() > 255) {
            throw new IllegalArgumentException(
                    "Invalid account ID");
        }

        TransactionType type;

        try {
            type = TransactionType.valueOf(
                    row[2].trim().toUpperCase(Locale.ROOT));

        } catch (IllegalArgumentException e) {

            throw new IllegalArgumentException(
                    "Invalid transaction type");
        }

        BigDecimal amount;

        try {
            amount = new BigDecimal(row[3].trim());

        } catch (NumberFormatException e) {

            throw new IllegalArgumentException(
                    "Invalid transaction amount");
        }

        if (amount.compareTo(BigDecimal.ZERO) <= 0) {

            throw new IllegalArgumentException(
                    "Amount must be greater than zero");
        }

        if (amount.scale() > 2 ||
                amount.precision() - amount.scale() > 17) {

            throw new IllegalArgumentException(
                    "Amount exceeds supported precision");
        }

        return TransactionRecord.builder()
                .job(job)
                .transactionId(transactionId)
                .accountId(accountId)
                .type(type)
                .amount(amount)
                .recordNumber(recordNumber)
                .build();
    }
}