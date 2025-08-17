package com.learningKafka.domain;

public record Book(
    Integer bookId,
    String bookName,
    String bookAuthor
) {
}
