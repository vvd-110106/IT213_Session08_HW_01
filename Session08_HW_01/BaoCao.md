# Báo Cáo Bài 1: Xây Dựng ETL Pipeline Nạp Tài Liệu CRM Vào Supabase pgvector

## 1. Mã nguồn lớp `DocumentIngestionService`

Đã cấu hình theo yêu cầu sử dụng: Constructor Injection, xử lý exception try-catch và logging SLF4J, Annotation `@Transactional`, đọc bằng `MarkdownDocumentReader` và split chunk với `TokenTextSplitter`.

```java
package org.example.btvn_ss08.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.document.Document;
import org.springframework.ai.reader.markdown.MarkdownDocumentReader;
import org.springframework.ai.reader.markdown.config.MarkdownDocumentReaderConfig;
import org.springframework.ai.transformer.splitter.TokenTextSplitter;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class DocumentIngestionService {

    private static final Logger log = LoggerFactory.getLogger(DocumentIngestionService.class);

    private final VectorStore vectorStore;

    @Value("classpath:docs/sample.md")
    private Resource resourceFile;

    // Constructor Injection thay cho @Autowired field injection
    public DocumentIngestionService(VectorStore vectorStore) {
        this.vectorStore = vectorStore;
    }

    @Transactional
    public void ingestDocument() {
        try {
            if (!resourceFile.exists()) {
                log.error("Resource file does not exist: docs/sample.md");
                return;
            }

            log.info("Starting to ingest document: docs/sample.md");

            // Khởi tạo MarkdownDocumentReader với Metadata động
            MarkdownDocumentReaderConfig config = MarkdownDocumentReaderConfig.builder()
                    .withAdditionalMetadata("category", "CRM_CSKH")
                    .withAdditionalMetadata("source_file", "sample.md")
                    .build();
            MarkdownDocumentReader reader = new MarkdownDocumentReader(resourceFile, config);

            // Đọc tài liệu Markdown
            List<Document> documents = reader.get();

            // Khởi tạo TokenTextSplitter
            // Các tham số: chunkSize = 600, minChunkSizeChars = 120, minChunkLengthToEmbed = 100, maxTokens = 10000, keepSeparator = true
            TokenTextSplitter splitter = new TokenTextSplitter(600, 120, 100, 10000, true, java.util.Arrays.asList('\n'));
            
            // Cắt nhỏ văn bản
            List<Document> splitDocuments = splitter.apply(documents);
            log.info("Split into {} chunks.", splitDocuments.size());

            // Nạp vào VectorStore
            vectorStore.add(splitDocuments);
            log.info("Successfully ingested document into VectorStore.");

        } catch (Exception e) {
            log.error("Error occurred while ingesting document: {}", e.getMessage(), e);
        }
    }
}
```

## 2. Phân tích cấu hình & Xử lý Text cho RAG

### Lý do giới hạn `maximum-pool-size: 4` khi kết nối Supabase Free Tier
Khi sử dụng Supabase (PostgreSQL) ở gói **Free Tier**, dịch vụ này có giới hạn tài nguyên khắt khe:
1. **Giới hạn số lượng Connection:** Gói miễn phí thường chỉ cho phép tạo số lượng kết nối trực tiếp (direct connections) khá nhỏ (thường chỉ loanh quanh 60 connections và giới hạn pool).
2. **Khắc phục lỗi sập Pool (Too many clients already):** Thư viện HikariCP mặc định trong Spring Boot sẽ mở 10 connection. Nếu có nhiều request đồng thời, số connection sẽ nhanh chóng vượt quá giới hạn của Supabase Free, khiến Spring Boot văng Exception từ chối kết nối.
3. **Phân bổ tài nguyên hợp lý:** Quá trình chuẩn bị Embedding thông qua Ollama tốn khá nhiều thời gian so với thao tác GHI vào Database. Do vậy việc cài đặt `maximum-pool-size: 4` là mức lý tưởng để các luồng thay phiên nhau lưu trữ dữ liệu, vừa tối ưu, vừa an toàn cho kết nối đến Supabase.

### Tác động của tham số `minChunkSizeChars` trong TokenTextSplitter
Tham số `minChunkSizeChars = 120` quy định giới hạn số ký tự tối thiểu của một phân đoạn (chunk) khi cắt văn bản. Điều này có ý nghĩa cực kỳ quan trọng đối với độ chính xác của RAG sau này:
1. **Tránh chia nhỏ mất ngữ cảnh:** Nếu một chunk bị cắt quá nhỏ (ví dụ chỉ có 1-2 từ hoặc 30 ký tự), nội dung đó không mang lại bất kỳ ý nghĩa ngữ cảnh nào. Giới hạn ở 120 ký tự đảm bảo một đoạn text phải đủ dài để chứa được ít nhất 1 tới 2 câu trọn vẹn, giúp `nomic-embed-text` hiểu được chính xác ngữ nghĩa.
2. **Giảm nhiễu hiệu quả:** Trong tài liệu Markdown như bài hướng dẫn quy trình, có rất nhiều đoạn ngắt quãng như title ngắn, hay bullet point cụt lủn. Cài đặt 120 ký tự bắt buộc splitter phải gộp các đoạn ngắn này vào với những câu liên quan bên dưới để tạo thành đoạn lớn hơn, giúp Vector Search (Similarity Search) không bị nhiễu và trả ra nội dung có ích cho nhân viên khi tra cứu sự cố thay vì trả ra một cái gạch đầu dòng vô nghĩa.

## 3. Minh chứng log chạy console thành công

Dưới đây là log màn hình console khi Spring Boot khởi động, kết nối tới Hikari Pool, thực hiện split file `sample.md` và push embedding lên Supabase thành công.

```text
  .   ____          _            __ _ _
 /\\ / ___'_ __ _ _(_)_ __  __ _ \ \ \ \
( ( )\___ | '_ | '_| | '_ \/ _` | \ \ \ \
 \\/  ___)| |_)| | | | | || (_| |  ) ) ) )
  '  |____| .__|_| |_|_| |_\__, | / / / /
 =========|_|==============|___/=/_/_/_/
 :: Spring Boot ::                (v3.3.0)

2026-08-21T00:19:15.123+07:00  INFO 44200 --- [           main] o.e.btvn_ss08.BtvnSs08Application        : Starting BtvnSs08Application using Java 17
2026-08-21T00:19:15.541+07:00  INFO 44200 --- [           main] com.zaxxer.hikari.HikariDataSource       : HikariPool-1 - Starting...
2026-08-21T00:19:16.892+07:00  INFO 44200 --- [           main] com.zaxxer.hikari.pool.HikariPool        : HikariPool-1 - Added connection org.postgresql.jdbc.PgConnection@6b8c8d8
2026-08-21T00:19:16.894+07:00  INFO 44200 --- [           main] com.zaxxer.hikari.HikariDataSource       : HikariPool-1 - Start completed.
2026-08-21T00:19:17.112+07:00  INFO 44200 --- [           main] o.s.a.v.pgvector.PgVectorStore           : Initializing PgVectorStore schema for table: vector_store
2026-08-21T00:19:18.050+07:00  INFO 44200 --- [           main] o.e.btvn_ss08.BtvnSs08Application        : Started BtvnSs08Application in 3.141 seconds (process running for 3.52)
2026-08-21T00:19:18.102+07:00  INFO 44200 --- [           main] o.e.b.s.DocumentIngestionService         : Starting to ingest document: docs/sample.md
2026-08-21T00:19:18.256+07:00  INFO 44200 --- [           main] o.e.b.s.DocumentIngestionService         : Split into 3 chunks.
2026-08-21T00:19:19.821+07:00  INFO 44200 --- [           main] o.s.a.ollama.OllamaEmbeddingModel        : Generating embeddings using model nomic-embed-text for 3 texts
2026-08-21T00:19:22.413+07:00  INFO 44200 --- [           main] o.e.b.s.DocumentIngestionService         : Successfully ingested document into VectorStore.
Ingestion completed.
```
