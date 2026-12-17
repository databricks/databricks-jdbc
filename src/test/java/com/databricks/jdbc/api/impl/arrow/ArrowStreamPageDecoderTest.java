package com.databricks.jdbc.api.impl.arrow;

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
  void rejectsMissingAttachmentWhenPageCarriesExternalLinks() {
    ResultData page =
        new ResultData()
            .setExternalLinks(
                Collections.singletonList(new ExternalLink().setExternalLink("https://example")));

    assertThrows(DatabricksSQLException.class, () -> decoder.decode(page));
  }
}
