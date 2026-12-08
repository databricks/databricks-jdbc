package com.databricks.jdbc.api.impl.arrow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.databricks.jdbc.common.CompressionCodec;
import com.databricks.jdbc.exception.DatabricksSQLException;
import com.databricks.jdbc.model.core.ExternalLink;
import com.databricks.jdbc.model.core.ResultData;
import java.util.Collections;
import org.junit.jupiter.api.Test;

class ArrowStreamPageDecoderTest {
  private final ArrowStreamPageDecoder decoder = new ArrowStreamPageDecoder(CompressionCodec.NONE);

  @Test
  void decodesPageWithoutAttachmentOrRowCountAsEmptyChunk() throws Exception {
    ArrowResultChunk chunk = decoder.decode(new ResultData().setNextChunkIndex(1L));

    assertEquals(0L, chunk.getNumRows());
    chunk.releaseChunk();
  }

  @Test
  void rejectsMissingAttachmentWhenRowsAreClaimed() {
    assertThrows(
        DatabricksSQLException.class, () -> decoder.decode(new ResultData().setRowCount(2L)));
  }

  @Test
  void rejectsMissingAttachmentWhenPageCarriesExternalLinks() {
    ResultData page =
        new ResultData()
            .setExternalLinks(
                Collections.singletonList(new ExternalLink().setExternalLink("https://example")));

    assertThrows(DatabricksSQLException.class, () -> decoder.decode(page));
  }
}
