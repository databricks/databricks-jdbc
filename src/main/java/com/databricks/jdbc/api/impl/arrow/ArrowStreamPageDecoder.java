package com.databricks.jdbc.api.impl.arrow;

import static com.databricks.jdbc.common.util.DecompressionUtil.decompressLazy;

import com.databricks.jdbc.common.CompressionCodec;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.core.ResultData;
import com.databricks.jdbc.model.telemetry.enums.DatabricksDriverErrorCode;
import java.io.InputStream;
import java.util.Collections;

/** Decodes a complete Arrow IPC stream from a SEA result attachment. */
final class ArrowStreamPageDecoder implements PageDecoder {
  private final CompressionCodec compressionCodec;

  ArrowStreamPageDecoder(CompressionCodec compressionCodec) {
    this.compressionCodec = compressionCodec;
  }

  @Override
  public ArrowResultChunk decode(ResultData page) throws DatabricksSQLException {
    byte[] attachment = page.getAttachment();
    if (attachment == null || attachment.length == 0) {
      // Proto3 JSON omits empty attachments and zero counts, so a zero-row page (final or a
      // continuation after next_chunk_index) may arrive with neither attachment nor row_count.
      // A page carrying external links has rows elsewhere; never treat it as empty.
      boolean hasExternalLinks =
          page.getExternalLinks() != null && !page.getExternalLinks().isEmpty();
      if (!hasExternalLinks && (page.getRowCount() == null || page.getRowCount() == 0L)) {
        ArrowResultChunk emptyChunk =
            ArrowResultChunk.builder().withChunkStatus(ChunkStatus.DOWNLOAD_SUCCEEDED).build();
        emptyChunk.setArrowData(
            new AbstractArrowResultChunk.ArrowData(
                Collections.emptyList(), Collections.emptyList(), 0L));
        return emptyChunk;
      }
      throw new DatabricksSQLException(
          "No inline Arrow data (attachment) in result",
          DatabricksDriverErrorCode.RESULT_SET_ERROR);
    }
    InputStream decompressedStream =
        decompressLazy(attachment, compressionCodec, "SEA inline Arrow chunk decompression");
    long rowCount = page.getRowCount() == null ? 0 : page.getRowCount();
    return ArrowResultChunk.builder().withInputStream(decompressedStream, rowCount).build();
  }
}
