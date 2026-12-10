from mkpipe.models import ConnectionConfig
from mkpipe_extractor_clickhouse import ClickhouseExtractor


def _extractor() -> ClickhouseExtractor:
    return ClickhouseExtractor(
        ConnectionConfig(
            variant='clickhouse', host='h', port=9000, database='db',
            user='u', password='p',
        )
    )


def test_watermark_literal_uses_utc_datetime64():
    literal = _extractor().watermark_literal('2026-12-10 09:11:51.128081+00', None)

    assert literal == "toDateTime64('2026-12-10 09:11:51.128081', 6, 'UTC')"


def test_naive_watermark_literal_is_quoted():
    assert _extractor().watermark_literal('2026-12-10 09:11:51', None) == "'2026-12-10 09:11:51'"
