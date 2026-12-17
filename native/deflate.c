#include <stdint.h>
#include <limits.h>
#include <zlib.h>

/* Use independent streams and strip the four-byte flush suffix. */
int64_t ws_deflate(const unsigned char *data, int64_t size, unsigned char *out, int64_t capacity) {
    if (size < 0 || size > UINT_MAX || capacity < 1 || capacity > UINT_MAX) return -1;
    z_stream stream = {0};
    if (deflateInit2(&stream, Z_DEFAULT_COMPRESSION, Z_DEFLATED, -15, 8, Z_DEFAULT_STRATEGY) != Z_OK) return -1;
    stream.next_in = (Bytef *)data;
    stream.avail_in = (uInt)size;
    stream.next_out = out;
    stream.avail_out = (uInt)capacity;
    int status = deflate(&stream, Z_SYNC_FLUSH);
    int64_t result = status == Z_OK && !stream.avail_in && stream.avail_out && stream.total_out >= 4
        ? (int64_t)stream.total_out - 4 : -1;
    deflateEnd(&stream);
    return result;
}

/* Return -2 for a full buffer so the caller can enforce its limit. */
int64_t ws_inflate(const unsigned char *data, int64_t size, unsigned char *out, int64_t capacity) {
    if (size < 4 || size > UINT_MAX || capacity < 1 || capacity > UINT_MAX) return -1;
    z_stream stream = {0};
    if (inflateInit2(&stream, -15) != Z_OK) return -1;
    stream.next_in = (Bytef *)data;
    stream.avail_in = (uInt)size;
    stream.next_out = out;
    stream.avail_out = (uInt)capacity;
    int status = inflate(&stream, Z_SYNC_FLUSH);
    /* RFC 7692 allows byte-aligned final blocks before the flush suffix. */
    while (status == Z_STREAM_END && stream.avail_in && stream.avail_out) {
        if (inflateResetKeep(&stream) != Z_OK) {
            inflateEnd(&stream);
            return -1;
        }
        status = inflate(&stream, Z_SYNC_FLUSH);
    }
    int64_t result = -1;
    if (!stream.avail_out) result = -2;
    else if (status == Z_OK || status == Z_BUF_ERROR) {
        if (!stream.avail_in && (stream.data_type & 128)) result = capacity - stream.avail_out;
    }
    inflateEnd(&stream);
    return result;
}
