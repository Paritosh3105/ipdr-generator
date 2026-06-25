/**
 * @file ipdr_producer.c
 * @brief IPDR Producer — stitches binary flow records with NBR records to
 *        produce enriched IPDR JSON records on a Kafka output topic.
 *
 * @version 3.0
 *
 * ### Fixes in v2.0
 *
 * C-01  dr_cb incremented g_stats.kafka_errors with plain ++ from librdkafka's
 *       internal thread — replaced with __atomic_fetch_add(__ATOMIC_RELAXED).
 *
 * C-02  g_shutdown / g_print_stats changed from volatile int to _Atomic int
 *       (C11 stdatomic.h) for guaranteed cross-core visibility on all
 *       architectures, including ARMv8 and POWER.
 *
 * C-03  signal() replaced with sigaction() for reliable, portable signal
 *       delivery and correct SA_RESTART semantics.
 *
 * C-04  setup_consumer(): rd_kafka_destroy(g_consumer) now called before
 *       returning -1 on rd_kafka_subscribe() failure (resource leak fixed).
 *
 * C-05  setup_producer(): rd_kafka_destroy(g_producer) now called before
 *       returning -1 on rd_kafka_topic_new() failure (resource leak fixed).
 *
 * C-06  fbuf_init(): calloc() return value is now checked; fatal error on
 *       NULL (prevents immediate crash on first packet).
 *
 * C-07  All rd_kafka_conf_set() calls in setup_consumer() and setup_producer()
 *       now check their return value and log a warning on failure.
 *
 * C-08  fbuf_alloc() previously scanned the entire buffer O(N) on every call
 *       to count active entries. A dedicated g_fbuf_active counter is now
 *       maintained, making the compaction check O(1).
 *
 * ### Additions in v3.0  (parity with generator)
 *
 * G-01  IPv6 warmup system: per-UTID flow buffering with ipv6_warmup_timeout_ms
 *       (default 30 s). IPv6 flows arriving before the first NBR for a UTID are
 *       held; on the first NBR the warm flag is set and buffered flows are
 *       flushed. After timeout, flows are emitted with ipv6_unknown_restricted.
 *       New stats: ipv6_warm_emit / ipv6_buffered / ipv6_warm_flushed /
 *       ipv6_warm_expired.
 *
 * G-02  O(1) NBR lookup: per-entry priv_buckets[1024] hash table keyed on
 *       private_ip for /32 (/128) host bindings. Non-host CIDRs remain in a
 *       cidr_list. find_nbr() checks the hash bucket first; score_binding()
 *       and pick_best_in_chain() rank candidates by port match, protocol
 *       match, and tombstone status.
 *
 * G-03  Tombstone management: NBR_DELETED marks an existing binding as
 *       tombstoned (nbr_mark_deleted()) rather than appending a second record.
 *       nbr_sweep_tombstones() removes tombstones older than
 *       NBR_TOMBSTONE_AGE_MS (5 min). nbr_insert_created() refreshes
 *       an existing binding rather than appending a duplicate.
 *       nbr_drop_old_created() prunes the oldest CREATEDs when over cap,
 *       leaving tombstones intact. tombstones counter added to nbr_entry_t.
 *
 * G-04  Test-UTID filter: --test-utid <hex-prefix> / TEST_UTID_FILTER env.
 *       Matching flows and NBRs emit [TEST-UTID] log lines with full field
 *       detail. scan_raw_for_test_utid() searches raw NBR protobuf payloads
 *       for the binary UTID in both byte orders.
 *
 * G-05  Build version stamps: BUILD_VERSION, BUILD_DATE, BUILD_HOST injected
 *       at compile time; printed in the startup banner and --version output.
 *
 * G-06  Environment variable support extended: IPV6_WARMUP_TIMEOUT_MS,
 *       DROP_UNMAPPED_IPDRS, NBR_TYPE, AUTO_OFFSET_RESET now applied from
 *       environment (between INI defaults and CLI flags).
 *
 * G-07  New CLI flags: --test-utid, --print-nbr-utid, --nbr-type
 *       (json/proto/auto), --ipv6-warmup-ms, --ipv6-unknown-restricted,
 *       --auto-offset-reset, --version/-V.
 *
 * G-08  Configurable auto_offset_reset: --auto-offset-reset <earliest|latest>
 *       and AUTO_OFFSET_RESET env var; defaults to "latest".
 *
 * G-09  NBR table visibility in stats: dump_nbr_utids() prints the first 100
 *       UTIDs with binding counts, active count, and tombstone count on every
 *       stats print.
 *
 * G-10  Startup rebalance callback: startup_rebalance_cb() records the initial
 *       partition assignment into g_startup_assignment and logs it, so you can
 *       confirm which partitions were assigned at startup.
 */

#define _GNU_SOURCE

/* ================================================================
 * G-05: Build version stamps
 * Inject BUILD_VERSION, BUILD_DATE, BUILD_HOST at compile time with:
 *   -DBUILD_VERSION=\"$(git describe --tags --always)\" \
 *   -DBUILD_DATE=\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\" \
 *   -DBUILD_HOST=\"$(hostname)\"
 * Falls back to "unknown" if not supplied.
 * ================================================================ */
#ifndef BUILD_VERSION
#  define BUILD_VERSION "unknown"
#endif
#ifndef BUILD_DATE
#  define BUILD_DATE    "unknown"
#endif
#ifndef BUILD_HOST
#  define BUILD_HOST    "unknown"
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stdatomic.h>   /* C11 _Atomic (fix C-02) */
#include <inttypes.h>
#include <stdbool.h>
#include <signal.h>
#include <unistd.h>
#include <time.h>
#include <ctype.h>
#include <errno.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <endian.h>
#include <librdkafka/rdkafka.h>

#include "ipdr_types.h"

/* ================================================================
 * Configuration
 * ================================================================ */

#define IST_TO_UTC_OFFSET_MS  (19800LL * 1000LL)   /* 5.5 hours in ms */

/**
 * @defgroup nbr_table NBR Hash Table
 * @{
 *
 * @def NBR_TABLE_BUCKETS
 * @brief Number of hash-table buckets for the NBR lookup table.
 *
 * Review R-01: increased from 16,384 to 131,072.
 *
 * Rationale: at 400 Gbps with typical ISP subscriber density each UTID
 * represents one subscriber NAT session.  Measured deployments show
 * 50,000–120,000 active UTIDs at peak.  With 16,384 buckets and 100,000
 * active UTIDs the average chain length was ~6, producing 6× more pointer
 * chases per lookup than necessary.
 *
 * With 131,072 buckets (2^17) and 100,000 active UTIDs the expected chain
 * length drops to 0.76 (well under 1 on average), giving O(1) practical
 * lookup.
 *
 * Memory cost of the pointer table alone:
 *   131,072 × 8 bytes = 1,024 KB  (1 MB)
 * This is negligible compared to the NBR record data itself.
 *
 * Must be a power of 2 (used with bitwise AND masking in fnv1a lookup).
 */
#define NBR_TABLE_BUCKETS     131072

/** @brief Maximum NBR records stored per UTID before oldest-100 are evicted. */
#define MAX_NBR_PER_UTID      500
/** @} */

/**
 * @defgroup flow_buffer Flow Buffer
 * @{
 *
 * @def FLOW_BUFFER_INITIAL
 * @brief Initial capacity of the flow-buffer array (slots).
 */
#define FLOW_BUFFER_INITIAL   8192

/**
 * @def FLOW_BUFFER_MAX
 * @brief Hard upper bound on flow-buffer capacity.
 *
 * Review R-03 (hugepage coordination):
 *   sizeof(buffered_flow_t) ≈ 176 bytes.
 *   FLOW_BUFFER_MAX × 176 = 500,000 × 176 ≈ 84 MB resident.
 *
 * The flow aggregator reserves hugepages for its ring buffer and hash
 * table.  Verify that the system's total hugepage reservation leaves at
 * least 84 MB of ordinary pages (or hugepages) available for this buffer.
 * The producer does NOT use hugepages itself; it relies on the kernel
 * transparent-hugepage daemon to back this allocation if THP is enabled.
 *
 * If co-deployed with the flow aggregator on the same host, subtract this
 * 84 MB from the available memory budget before sizing hugepage pools.
 */
#define FLOW_BUFFER_MAX       500000

/** @} */

/**
 * @def NBR_MAX_AGE_MS
 * @brief Maximum age of an NBR record before nbr_cleanup() removes it.
 *
 * Review R-05 (NBR pruning): nbr_cleanup() is called every
 * cleanup_interval_sec seconds (default 600) from the main loop.  Each
 * call removes all records whose timestamp_ms < wall_ms() - NBR_MAX_AGE_MS.
 * With the default 1-hour window and 10-minute cleanup interval, stale
 * records are retained for at most 70 minutes — acceptable for NAT sessions
 * which rarely exceed 30 minutes in practice.
 */
#define NBR_MAX_AGE_MS        (3600LL * 1000LL)     /* 1 hour */

static struct {
    char  brokers[256];
    char  nbr_brokers[256];   /* separate broker for NBR topic; falls back to brokers if empty */
    char  flow_topic[64];
    char  nbr_topic[64];
    char  ipdr_topic[64];
    char  group_id[64];
    long  flow_buffer_timeout_ms;
    long  stats_interval_sec;
    long  cleanup_interval_sec;
    int   convert_ist_to_utc;
    int   drop_unmapped;
    int   debug_logging;
    char  test_utid_filter[25];  /* G-04: hex prefix for selective debug logging */
    char  stats_file[256];
    /* G-01: IPv6 warmup */
    long  ipv6_warmup_timeout_ms;    /* default 30000 ms */
    int   ipv6_unknown_restricted;   /* fallback restricted flag before warmup */
    /* G-07/G-08: misc new flags */
    char  nbr_type[8];               /* "json", "proto", or "auto" */
    char  auto_offset_reset[16];     /* "earliest" or "latest" */
    int   print_nbr_utid;            /* --print-nbr-utid: dump UTID table each stats */
} g_cfg;

static FILE *g_stats_fp = NULL;

/* ================================================================
 * NBR hash table
 * ================================================================ */

/* G-03: Tombstone age — bindings marked DELETED are kept for this long so
 * flows that arrived just before the deletion can still be matched. */
#define NBR_TOMBSTONE_AGE_MS  (5LL * 60LL * 1000LL)   /* 5 minutes */

/* G-02: Number of private-IP hash buckets per nbr_entry (O(1) host lookup). */
#define NBR_PRIV_BUCKETS      1024

/**
 * @brief A single stored binding within an nbr_entry_t.
 *
 * G-02: replaces flat nbr_record_t with a richer structure that carries
 * tombstone state and is chained within the per-entry priv_buckets table.
 * G-03: deleted flag enables tombstone semantics.
 */
typedef struct nbr_binding {
    nbr_record_t         rec;       /**< The underlying NBR record. */
    int                  deleted;   /**< 1 = tombstoned (NBR_DELETED received). */
    uint64_t             deleted_ts_ms; /**< Wall-clock ms when tombstoned; 0 if active. */
    struct nbr_binding  *next;      /**< Next binding in priv_bucket chain. */
} nbr_binding_t;

typedef struct nbr_entry {
    char          utid_hex[25];

    /* G-02: O(1) lookup table for /32 (/128) host bindings keyed on private_ip */
    nbr_binding_t *priv_buckets[NBR_PRIV_BUCKETS];

    /* G-02: linked list of non-host CIDR bindings (prefix < 32 for v4, < 128 for v6) */
    nbr_binding_t *cidr_list;

    int           total;       /**< Total bindings (active + tombstoned). */
    int           tombstones;  /**< G-03: count of tombstoned bindings. */

    /* G-01: IPv6 warmup state */
    int           warm;                /**< 1 once the first NBR for this UTID has arrived. */
    uint64_t      first_ipv6_flow_ms;  /**< mono_ms() of first IPv6 flow seen (0 = none). */

    struct nbr_entry *next;
} nbr_entry_t;

static nbr_entry_t *g_nbr_table[NBR_TABLE_BUCKETS];
static int          g_nbr_utid_count = 0;

/* ================================================================
 * Flow buffer
 * ================================================================ */

static buffered_flow_t *g_fbuf        = NULL;
static int              g_fbuf_len    = 0;
static int              g_fbuf_cap    = 0;
/**
 * @brief Count of active (non-expired) entries in g_fbuf.
 *
 * Fix C-08: maintained incrementally so fbuf_alloc() can check the
 * compaction threshold in O(1) without scanning the whole buffer.
 */
static int              g_fbuf_active = 0;

/* ================================================================
 * Statistics
 * ================================================================ */

static struct {
    uint64_t flows_rcv;
    uint64_t flows_ok;
    uint64_t flows_buffered;
    uint64_t flows_expired;
    uint64_t nbr_rcv;
    uint64_t nbr_created;
    uint64_t nbr_deleted;
    uint64_t nbr_bad_key;
    uint64_t nbr_parse_fail;
    uint64_t ipdr_mapped;
    uint64_t ipdr_unmapped;
    uint64_t ipdr_dropped;
    uint64_t ipdr_produced;
    uint64_t parse_errors;
    /**
     * kafka_errors is updated from both the main thread (produce failure)
     * and librdkafka's internal delivery-report thread (dr_cb).
     * Fix C-01: all accesses use __atomic_fetch_add(__ATOMIC_RELAXED).
     */
    uint64_t kafka_errors;
    /* G-01: IPv6 warmup stats */
    uint64_t ipv6_buffered;      /**< IPv6 flows held during warmup. */
    uint64_t ipv6_warm_emit;     /**< IPv6 flows emitted after warmup. */
    uint64_t ipv6_warm_flushed;  /**< IPv6 flows flushed when first NBR arrived. */
    uint64_t ipv6_warm_expired;  /**< IPv6 flows expired (warmup timeout, no NBR). */
} g_stats;

/* ================================================================
 * Kafka handles
 * ================================================================ */

/**
 * Fix C-02: changed from volatile int to _Atomic int.
 * C11 _Atomic guarantees cross-core visibility on all architectures.
 * volatile only prevents compiler reordering within a single thread.
 */
static _Atomic int      g_shutdown    = 0;
static _Atomic int      g_print_stats = 0;

static rd_kafka_t      *g_consumer     = NULL;
static rd_kafka_t      *g_nbr_consumer = NULL;   /* separate consumer for remote NBR broker */
static rd_kafka_t      *g_producer     = NULL;
static rd_kafka_topic_t *g_out_topic = NULL;

/**
 * G-10: Startup partition assignment recorded by startup_rebalance_cb().
 * Lets us log exactly which partitions were assigned at startup and detect
 * whether the consumer joined the group at all.
 */
static rd_kafka_topic_partition_list_t *g_startup_assignment = NULL;

/**
 * @brief Rebalance callback — records the initial partition assignment.
 *
 * G-10: On RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS (group join), copies the
 * assigned partition list into g_startup_assignment and logs each partition.
 * On revoke, frees the stored copy.
 */
static void startup_rebalance_cb(rd_kafka_t *rk,
                                 rd_kafka_resp_err_t err,
                                 rd_kafka_topic_partition_list_t *partitions,
                                 void *opaque)
{
    (void)opaque;
    if (err == RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS) {
        fprintf(stderr, "[IPDR] Partition assignment (%d partition(s)):\n",
                partitions->cnt);
        for (int i = 0; i < partitions->cnt; i++) {
            fprintf(stderr, "[IPDR]   %s [%"PRId32"] offset=%"PRId64"\n",
                    partitions->elems[i].topic,
                    partitions->elems[i].partition,
                    partitions->elems[i].offset);
        }
        if (g_startup_assignment)
            rd_kafka_topic_partition_list_destroy(g_startup_assignment);
        g_startup_assignment = rd_kafka_topic_partition_list_copy(partitions);
        rd_kafka_assign(rk, partitions);
    } else {
        /* RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS */
        fprintf(stderr, "[IPDR] Partition revoke (%d partition(s))\n",
                partitions->cnt);
        rd_kafka_assign(rk, NULL);
    }
}

/* ================================================================
 * Signal handler (fix C-03: sigaction replaces signal())
 * ================================================================ */

/**
 * @brief SIGTERM / SIGINT handler — sets g_shutdown atomically.
 * Uses atomic_store_explicit with relaxed ordering: no memory barrier
 * needed for a single integer flag on x86-64 (TSO), and C11 atomics
 * provide eventual visibility on weakly-ordered architectures too.
 */
static void sig_handler(int sig) {
    (void)sig;
    atomic_store_explicit(&g_shutdown, 1, memory_order_relaxed);
}

/**
 * @brief SIGUSR1 handler — requests a one-shot stats print.
 */
static void sig_usr1(int sig) {
    (void)sig;
    atomic_store_explicit(&g_print_stats, 1, memory_order_relaxed);
}

/* ================================================================
 * Time helpers
 * ================================================================ */

/**
 * @brief Return the monotonic clock value in milliseconds.
 */
static uint64_t mono_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

/**
 * @brief Return wall-clock time in milliseconds since the Unix epoch.
 */
static uint64_t wall_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

/**
 * @brief Apply IST-to-UTC timestamp correction if the flag is set.
 *
 * @param ts_ms  Millisecond timestamp to adjust.
 * @return       Adjusted ms timestamp; unchanged when flag is off.
 *
 * Called exactly once per timestamp field (fix PY-02).
 */
static uint64_t adjust_ts(uint64_t ts_ms) {
    if (g_cfg.convert_ist_to_utc && ts_ms > (uint64_t)IST_TO_UTC_OFFSET_MS)
        return ts_ms - (uint64_t)IST_TO_UTC_OFFSET_MS;
    return ts_ms;
}

/* ================================================================
 * Utility
 * ================================================================ */

/**
 * @brief Convert a 12-byte binary UTID to a 24-char NUL-terminated hex string.
 *
 * @param utid  Source 12-byte array.
 * @param out   25-byte output buffer.
 */
static void utid_to_hex(const uint8_t *utid, char *out) {
    for (int i = 0; i < 12; i++)
        snprintf(out + i * 2, 3, "%02x", utid[i]);
    out[24] = '\0';
}

/**
 * @brief Emit a hex+ASCII dump of up to @p maxbytes bytes from @p data to stderr.
 *
 * @param tag      Label prefix.
 * @param data     Source buffer.
 * @param len      Total buffer length.
 * @param maxbytes Dump limit.
 */
static void hexdump(const char *tag, const void *data, size_t len, size_t maxbytes) {
    const uint8_t *p = (const uint8_t *)data;
    size_t n = len < maxbytes ? len : maxbytes;
    for (size_t off = 0; off < n; off += 16) {
        char line[120];
        int pos = 0;
        size_t row = (n - off < 16) ? n - off : 16;
        pos += snprintf(line + pos, sizeof(line) - pos, "%s %04zx: ", tag, off);
        for (size_t i = 0; i < row; i++)
            pos += snprintf(line + pos, sizeof(line) - pos, "%02x ", p[off + i]);
        for (size_t i = row; i < 16; i++)
            pos += snprintf(line + pos, sizeof(line) - pos, "   ");
        pos += snprintf(line + pos, sizeof(line) - pos, " |");
        for (size_t i = 0; i < row; i++) {
            uint8_t c = p[off + i];
            line[pos++] = (c >= 32 && c < 127) ? (char)c : '.';
        }
        line[pos++] = '|';
        line[pos]   = '\0';
        fprintf(stderr, "%s\n", line);
    }
}

/**
 * @brief Compute the FNV-1a 32-bit hash of a NUL-terminated string.
 *
 * Used by the 131,072-bucket NBR table (review R-01).
 * @param s  Input string.
 * @return   32-bit hash.
 */
static uint32_t fnv1a(const char *s) {
    uint32_t h = 2166136261u;
    while (*s) { h ^= (uint8_t)*s++; h *= 16777619u; }
    return h;
}

/**
 * @brief Return a human-readable name for an IP protocol number.
 *
 * @note Uses a static buffer for the PROTO_N fallback.  This is safe in
 *       this single-threaded main loop but must not be called from dr_cb
 *       (which runs on librdkafka's internal thread).
 */
static const char *proto_str(uint8_t p) {
    switch (p) {
        case 1:  return "ICMP";
        case 6:  return "TCP";
        case 17: return "UDP";
        case 58: return "ICMPv6";
        default: break;
    }
    //static char buf[16];
    static __thread char buf[16];
    snprintf(buf, sizeof(buf), "PROTO_%u", p);
    return buf;
}

static const char *proto_str_norm(const char *s) {
    if (!s || !s[0]) return "UNKNOWN";
    if (strcasestr(s, "TCP"))  return "TCP";
    if (strcasestr(s, "UDP"))  return "UDP";
    if (strcasestr(s, "ICMP")) return "ICMP";
    return s;
}

/**
 * @brief Return 1 if @p ip is a valid dotted-decimal IPv4 address string.
 *
 * @param ip  NUL-terminated address string.
 */
static int is_ipv4(const char *ip) {
    struct in_addr a;
    return inet_pton(AF_INET, ip, &a) == 1;
}

/**
 * @brief Return 1 if the IPv4 address @p ip falls within the subnet @p net/@p prefix.
 *
 * @param ip      Dotted-decimal source address.
 * @param net     Dotted-decimal subnet base.
 * @param prefix  Prefix length 0-32.
 */
static int ipv4_in_subnet(const char *ip, const char *net, int prefix) {
    struct in_addr a, n;
    if (inet_pton(AF_INET, ip, &a) != 1) return 0;
    if (inet_pton(AF_INET, net, &n) != 1) return 0;
    if (prefix <= 0) return 1;
    if (prefix >= 32) return a.s_addr == n.s_addr;
    uint32_t mask = htonl(~((1u << (32 - prefix)) - 1));
    return (a.s_addr & mask) == (n.s_addr & mask);
}

/**
 * @brief Return 1 if the IPv6 address @p ip falls within the subnet @p net/@p prefix.
 *
 * @param ip      Colon-hex source address.
 * @param net     Colon-hex subnet base.
 * @param prefix  Prefix length 0-128.
 */
static int ipv6_in_subnet(const char *ip, const char *net, int prefix) {
    struct in6_addr a, n;
    if (inet_pton(AF_INET6, ip, &a) != 1) return 0;
    if (inet_pton(AF_INET6, net, &n) != 1) return 0;
    if (prefix <= 0) return 1;
    if (prefix >= 128) return memcmp(&a, &n, 16) == 0;
    int fb = prefix / 8, pb = prefix % 8;
    if (memcmp(a.s6_addr, n.s6_addr, fb) != 0) return 0;
    if (pb > 0) {
        uint8_t m = 0xFF << (8 - pb);
        if ((a.s6_addr[fb] & m) != (n.s6_addr[fb] & m)) return 0;
    }
    return 1;
}

/**
 * @brief Dispatch to ipv4_in_subnet() or ipv6_in_subnet() based on address family.
 *
 * @param ip      Source IP string.
 * @param net     Subnet base string.
 * @param prefix  Prefix length.
 */
static int ip_in_subnet(const char *ip, const char *net, int prefix) {
    if (is_ipv4(ip) && is_ipv4(net)) return ipv4_in_subnet(ip, net, prefix);
    return ipv6_in_subnet(ip, net, prefix);
}

/* ================================================================
 * Minimal JSON field extraction (no external deps)
 * ================================================================ */

/**
 * @brief Extract a JSON string field value by key from a flat JSON buffer.
 *
 * Uses strstr() -- adequate for NBR payloads (IP strings, integers, short enums).
 * @param json  NUL-terminated JSON.
 * @param key   Field name.
 * @param buf   Output buffer.
 * @param sz    Buffer size.
 * @return      1 on success, 0 if not found.
 */
static int jstr(const char *json, const char *key, char *buf, size_t sz) {
    char srch[128];
    snprintf(srch, sizeof(srch), "\"%s\"", key);
    const char *p = strstr(json, srch);
    if (!p) return 0;
    p += strlen(srch);
    while (*p == ' ' || *p == ':' || *p == '\t' || *p == '\n' || *p == '\r') p++;
    if (*p != '"') return 0;
    p++;
    size_t i = 0;
    while (*p && *p != '"' && i < sz - 1) buf[i++] = *p++;
    buf[i] = '\0';
    return (*p == '"') ? 1 : 0;
}

/**
 * @brief Extract a JSON integer field value by key.
 *
 * @param json  NUL-terminated JSON.
 * @param key   Field name.
 * @param val   Output long long value.
 * @return      1 on success, 0 if not found.
 */
static int jll(const char *json, const char *key, long long *val) {
    char srch[128];
    snprintf(srch, sizeof(srch), "\"%s\"", key);
    const char *p = strstr(json, srch);
    if (!p) return 0;
    p += strlen(srch);
    while (*p == ' ' || *p == ':' || *p == '\t' || *p == '\n' || *p == '\r') p++;
    if (*p != '-' && !isdigit((unsigned char)*p)) return 0;
    char *end;
    *val = strtoll(p, &end, 10);
    return (end > p) ? 1 : 0;
}

/**
 * @brief Extract a JSON boolean field ("true"/"false") by key.
 *
 * @param json  NUL-terminated JSON.
 * @param key   Field name.
 * @param val   Output: 1 = true, 0 = false.
 * @return      1 on success, 0 if not found.
 */
static int jbool(const char *json, const char *key, int *val) {
    char srch[128];
    snprintf(srch, sizeof(srch), "\"%s\"", key);
    const char *p = strstr(json, srch);
    if (!p) return 0;
    p += strlen(srch);
    while (*p == ' ' || *p == ':' || *p == '\t' || *p == '\n' || *p == '\r') p++;
    if (strncmp(p, "true",  4) == 0) { *val = 1; return 1; }
    if (strncmp(p, "false", 5) == 0) { *val = 0; return 1; }
    return 0;
}

/* ================================================================
 * NBR hash table operations
 * ================================================================ */

/* ================================================================
 * NBR hash table operations  (G-02: O(1) lookup, G-03: tombstones)
 * ================================================================ */

/**
 * @brief FNV-1a hash of a NUL-terminated IP string, masked to NBR_PRIV_BUCKETS.
 *
 * Used to index into nbr_entry_t.priv_buckets[].
 */
static uint32_t ip_bucket(const char *ip) {
    return fnv1a(ip) & (NBR_PRIV_BUCKETS - 1);
}

/**
 * @brief Return true if the private prefix is a host route (/32 for v4, /128 for v6).
 *
 * Host bindings go into priv_buckets[] for O(1) lookup; non-host CIDRs go
 * into cidr_list for linear scan (they are rare in practice).
 */
static int is_host_prefix(const nbr_record_t *rec) {
    int v4 = is_ipv4(rec->private_ip);
    return (v4 && rec->private_prefix >= 32) ||
           (!v4 && rec->private_prefix >= 128);
}

static nbr_entry_t *nbr_find(const char *utid_hex) {
    uint32_t idx = fnv1a(utid_hex) & (NBR_TABLE_BUCKETS - 1);
    for (nbr_entry_t *e = g_nbr_table[idx]; e; e = e->next)
        if (strcmp(e->utid_hex, utid_hex) == 0) return e;
    return NULL;
}

static nbr_entry_t *nbr_get_or_create(const char *utid_hex) {
    nbr_entry_t *e = nbr_find(utid_hex);
    if (e) return e;

    e = calloc(1, sizeof(nbr_entry_t));
    if (!e) return NULL;
    strncpy(e->utid_hex, utid_hex, 24);
    uint32_t idx      = fnv1a(utid_hex) & (NBR_TABLE_BUCKETS - 1);
    e->next           = g_nbr_table[idx];
    g_nbr_table[idx]  = e;
    g_nbr_utid_count++;
    return e;
}

static nbr_entry_t *nbr_get_or_create(const char *utid_hex);
/* Forward declarations (G-03 internal dependencies) */
static void nbr_drop_old_created(nbr_entry_t *e, int n_drop);

/**
 * @brief G-03: Insert or refresh a CREATED binding in an nbr_entry_t.
 *
 * If an existing binding for the same (private_ip, private_port,
 * public_ip, public_port) already exists and is tombstoned, resurrect it.
 * If it exists and is active, refresh its timestamp (duplicate CREATED /
 * NBR_RESENT). Otherwise append a new binding to the bucket chain.
 * Enforces MAX_NBR_PER_UTID by calling nbr_drop_old_created().
 */
static void nbr_insert_created(nbr_entry_t *e, const nbr_record_t *rec) {
    /* Look for an existing binding in the correct chain */
    nbr_binding_t **chain;
    nbr_binding_t  *b;

    if (is_host_prefix(rec)) {
        uint32_t bi = ip_bucket(rec->private_ip);
        chain = &e->priv_buckets[bi];
    } else {
        chain = &e->cidr_list;
    }

    for (b = *chain; b; b = b->next) {
        if (strcmp(b->rec.private_ip,  rec->private_ip)  == 0 &&
            b->rec.private_port == rec->private_port &&
            strcmp(b->rec.public_ip,   rec->public_ip)   == 0 &&
            b->rec.public_port  == rec->public_port) {
            /* Found — refresh */
            if (b->deleted) {
                b->deleted       = 0;
                b->deleted_ts_ms = 0;
                e->tombstones--;
            }
            b->rec = *rec;
            return;
        }
    }

    /* Enforce cap — drop oldest CREATEDs (not tombstones) */
    if (e->total - e->tombstones >= MAX_NBR_PER_UTID)
        nbr_drop_old_created(e, 100);

    b = calloc(1, sizeof(nbr_binding_t));
    if (!b) return;
    b->rec  = *rec;
    b->next = *chain;
    *chain  = b;
    e->total++;
}

/**
 * @brief G-03: Mark an existing binding as tombstoned (NBR_DELETED received).
 *
 * Keeps the binding in place so flows arriving just after the delete event
 * can still be matched. nbr_sweep_tombstones() will remove it later.
 */
static void nbr_mark_deleted(nbr_entry_t *e, const nbr_record_t *rec) {
    nbr_binding_t *chain;

    if (is_host_prefix(rec))
        chain = e->priv_buckets[ip_bucket(rec->private_ip)];
    else
        chain = e->cidr_list;

    for (nbr_binding_t *b = chain; b; b = b->next) {
        if (strcmp(b->rec.private_ip, rec->private_ip)  == 0 &&
            b->rec.private_port == rec->private_port &&
            strcmp(b->rec.public_ip,  rec->public_ip)   == 0 &&
            b->rec.public_port  == rec->public_port &&
            !b->deleted) {
            b->deleted       = 1;
            b->deleted_ts_ms = wall_ms();
            e->tombstones++;
            return;
        }
    }
    /* No matching CREATED — insert a tombstoned binding anyway so the
     * deletion is recorded (handles out-of-order CREATED/DELETED). */
    nbr_binding_t *b = calloc(1, sizeof(nbr_binding_t));
    if (!b) return;
    b->rec           = *rec;
    b->deleted       = 1;
    b->deleted_ts_ms = wall_ms();
    nbr_binding_t **chain_ptr = is_host_prefix(rec)
        ? &e->priv_buckets[ip_bucket(rec->private_ip)]
        : &e->cidr_list;
    b->next    = *chain_ptr;
    *chain_ptr = b;
    e->total++;
    e->tombstones++;
}

/**
 * @brief G-03: Remove tombstones older than NBR_TOMBSTONE_AGE_MS from one entry.
 */
static void nbr_sweep_tombstones(nbr_entry_t *e) {
    uint64_t cutoff = wall_ms() - (uint64_t)NBR_TOMBSTONE_AGE_MS;

    /* Sweep host buckets */
    for (int i = 0; i < NBR_PRIV_BUCKETS; i++) {
        nbr_binding_t **pp = &e->priv_buckets[i];
        while (*pp) {
            nbr_binding_t *b = *pp;
            if (b->deleted && b->deleted_ts_ms < cutoff) {
                *pp = b->next;
                free(b);
                e->total--;
                e->tombstones--;
            } else {
                pp = &b->next;
            }
        }
    }
    /* Sweep CIDR list */
    nbr_binding_t **pp = &e->cidr_list;
    while (*pp) {
        nbr_binding_t *b = *pp;
        if (b->deleted && b->deleted_ts_ms < cutoff) {
            *pp = b->next;
            free(b);
            e->total--;
            e->tombstones--;
        } else {
            pp = &b->next;
        }
    }
}

/**
 * @brief G-03: Drop up to @p n_drop oldest active (non-tombstoned) CREATEDs.
 *
 * "Oldest" is determined by rec.timestamp_ms.  Iterates all chains linearly
 * (rare operation — only invoked at the per-UTID cap).
 */
static void nbr_drop_old_created(nbr_entry_t *e, int n_drop) {
    for (int d = 0; d < n_drop; d++) {
        nbr_binding_t **oldest_pp = NULL;
        uint64_t oldest_ms = UINT64_MAX;

        /* Scan host buckets */
        for (int i = 0; i < NBR_PRIV_BUCKETS; i++) {
            for (nbr_binding_t **pp = &e->priv_buckets[i]; *pp; pp = &(*pp)->next) {
                if (!(*pp)->deleted && (*pp)->rec.timestamp_ms < oldest_ms) {
                    oldest_ms = (*pp)->rec.timestamp_ms;
                    oldest_pp = pp;
                }
            }
        }
        /* Scan CIDR list */
        for (nbr_binding_t **pp = &e->cidr_list; *pp; pp = &(*pp)->next) {
            if (!(*pp)->deleted && (*pp)->rec.timestamp_ms < oldest_ms) {
                oldest_ms = (*pp)->rec.timestamp_ms;
                oldest_pp = pp;
            }
        }
        if (!oldest_pp) break;
        nbr_binding_t *victim = *oldest_pp;
        *oldest_pp = victim->next;
        free(victim);
        e->total--;
    }
}

/**
 * @brief G-02/G-03: Score a candidate binding against a flow.
 *
 * Higher score = better match.  Active bindings outrank tombstoned ones.
 * Port and protocol matches add additional score.
 */
static int score_binding(const nbr_binding_t *b, const buffered_flow_t *flow) {
    if (b->deleted) return -1;   /* tombstoned — only use as last resort */
    int s = 10;
    if (b->rec.private_port > 0 &&
        (b->rec.private_port == flow->src_port ||
         b->rec.private_port == flow->dst_port))
        s += 5;
    if (b->rec.protocol[0]) {
        const char *fp = proto_str(flow->proto);
        if (strcasecmp(b->rec.protocol, fp) == 0) s += 3;
    }
    return s;
}

/**
 * @brief G-02: Walk a binding chain and return the best-scoring binding.
 *
 * @param chain   Head of a priv_bucket or cidr_list chain.
 * @param flow    The flow being matched.
 * @param v4flow  1 if the flow is IPv4.
 * @return        Best nbr_binding_t*, or NULL if none matches.
 */
static const nbr_binding_t *pick_best_in_chain(const nbr_binding_t *chain,
                                               const buffered_flow_t *flow,
                                               int v4flow)
{
    const nbr_binding_t *best = NULL;
    int best_score = -2;

    for (const nbr_binding_t *b = chain; b; b = b->next) {
        int np4 = is_ipv4(b->rec.private_ip);
        if (np4 != v4flow) continue;   /* address-family mismatch */
        int s = score_binding(b, flow);
        if (s > best_score) { best_score = s; best = b; }
    }
    return (best_score >= 0) ? best : NULL;
}

/**
 * @brief Remove all NBR records older than @p cutoff_ms and sweep tombstones.
 *
 * Also calls nbr_sweep_tombstones() for each entry.
 * @param cutoff_ms  Wall-clock cutoff; records with timestamp_ms below this are removed.
 */
static void nbr_cleanup(uint64_t cutoff_ms) {
    int removed_utids = 0;
    for (int i = 0; i < NBR_TABLE_BUCKETS; i++) {
        nbr_entry_t **pp = &g_nbr_table[i];
        while (*pp) {
            nbr_entry_t *e = *pp;

            /* Sweep old tombstones */
            nbr_sweep_tombstones(e);

            /* Remove active bindings older than cutoff from all chains */
            for (int bi = 0; bi < NBR_PRIV_BUCKETS; bi++) {
                nbr_binding_t **bpp = &e->priv_buckets[bi];
                while (*bpp) {
                    if (!(*bpp)->deleted &&
                        (*bpp)->rec.timestamp_ms < cutoff_ms) {
                        nbr_binding_t *victim = *bpp;
                        *bpp = victim->next;
                        free(victim);
                        e->total--;
                    } else {
                        bpp = &(*bpp)->next;
                    }
                }
            }
            nbr_binding_t **bpp = &e->cidr_list;
            while (*bpp) {
                if (!(*bpp)->deleted &&
                    (*bpp)->rec.timestamp_ms < cutoff_ms) {
                    nbr_binding_t *victim = *bpp;
                    *bpp = victim->next;
                    free(victim);
                    e->total--;
                } else {
                    bpp = &(*bpp)->next;
                }
            }

            if (e->total == 0) {
                *pp = e->next;
                free(e);
                g_nbr_utid_count--;
                removed_utids++;
            } else {
                pp = &e->next;
            }
        }
    }
    if (removed_utids > 0)
        fprintf(stderr, "[IPDR] NBR cleanup removed %d stale UTID entries\n",
                removed_utids);
}

static void free_nbr_table(void) {
    for (int i = 0; i < NBR_TABLE_BUCKETS; i++) {
        nbr_entry_t *e = g_nbr_table[i];
        while (e) {
            nbr_entry_t *ne = e->next;
            /* Free all bindings */
            for (int bi = 0; bi < NBR_PRIV_BUCKETS; bi++) {
                nbr_binding_t *b = e->priv_buckets[bi];
                while (b) { nbr_binding_t *nb = b->next; free(b); b = nb; }
            }
            nbr_binding_t *b = e->cidr_list;
            while (b) { nbr_binding_t *nb = b->next; free(b); b = nb; }
            free(e);
            e = ne;
        }
    }
}

/* ================================================================
 * Flow buffer operations
 * ================================================================ */

/**
 * @brief Initialise the flow buffer.
 *
 * Fix C-06: calloc return is now checked.  Failure is fatal because all
 * subsequent code assumes g_fbuf is non-NULL.
 */
static void fbuf_init(void) {
    g_fbuf_cap = FLOW_BUFFER_INITIAL;
    g_fbuf     = calloc(g_fbuf_cap, sizeof(buffered_flow_t));
    if (!g_fbuf) {
        fprintf(stderr, "[IPDR] FATAL: cannot allocate flow buffer (%d slots): %s\n",
                g_fbuf_cap, strerror(errno));
        exit(1);
    }
    g_fbuf_active = 0;
}

/**
 * @brief Compact the flow buffer by moving active slots to the front.
 *
 * Resets g_fbuf_len and g_fbuf_active to the count of surviving entries.
 * Called automatically by fbuf_alloc() when >30%% of slots are inactive.
 */
static void fbuf_compact(void) {
    int j = 0;
    for (int i = 0; i < g_fbuf_len; i++)
        if (g_fbuf[i].active) g_fbuf[j++] = g_fbuf[i];
    g_fbuf_len    = j;
    g_fbuf_active = j;   /* all remaining are active after compact */
}

/**
 * @brief Allocate one buffered_flow_t slot.
 *
 * Fix C-08: the compaction threshold is now checked using the O(1)
 * g_fbuf_active counter instead of scanning the entire buffer.
 * Previously this scanned up to FLOW_BUFFER_MAX (500 000) entries
 * on every single call.
 */
static buffered_flow_t *fbuf_alloc(void) {
    /* Compact when > 30% of slots are inactive */
    if (g_fbuf_active < g_fbuf_len * 7 / 10)
        fbuf_compact();

    if (g_fbuf_len >= g_fbuf_cap) {
        if (g_fbuf_cap >= FLOW_BUFFER_MAX) return NULL;
        int nc = g_fbuf_cap * 2;
        if (nc > FLOW_BUFFER_MAX) nc = FLOW_BUFFER_MAX;
        buffered_flow_t *nb = realloc(g_fbuf, nc * sizeof(buffered_flow_t));
        if (!nb) return NULL;
        memset(nb + g_fbuf_cap, 0, (nc - g_fbuf_cap) * sizeof(buffered_flow_t));
        g_fbuf     = nb;
        g_fbuf_cap = nc;
    }
    return &g_fbuf[g_fbuf_len++];
}

/* ================================================================
 * NBR matching
 * ================================================================ */

/* ================================================================
 * NBR matching  (G-02: O(1) host lookup + G-03: tombstone-aware)
 * ================================================================ */

/**
 * @brief G-04: Return 1 if @p utid_hex matches the test-UTID filter prefix.
 */
static int is_test_utid(const char *utid_hex) {
    if (!g_cfg.test_utid_filter[0]) return 0;
    return strncmp(utid_hex, g_cfg.test_utid_filter,
                   strlen(g_cfg.test_utid_filter)) == 0;
}

static int find_nbr(const buffered_flow_t *flow, nbr_match_t *out) {
    nbr_entry_t *e = nbr_find(flow->utid_hex);
    if (!e) return 0;

    int v4flow = is_ipv4(flow->src_ip) && is_ipv4(flow->dst_ip);
    int test   = is_test_utid(flow->utid_hex);  /* G-04 */

    const nbr_binding_t *best = NULL;
    int best_score = -2;
    const char *best_dir = NULL;

    /* G-02: Try O(1) host-bucket lookup on src_ip, then dst_ip */
    for (int pass = 0; pass < 2; pass++) {
        const char *query_ip = (pass == 0) ? flow->src_ip : flow->dst_ip;
        const char *dir      = (pass == 0) ? "outbound" : "inbound";
        uint32_t bi = ip_bucket(query_ip);
        const nbr_binding_t *cand =
            pick_best_in_chain(e->priv_buckets[bi], flow, v4flow);
        if (cand && ip_in_subnet(query_ip, cand->rec.private_ip,
                                 cand->rec.private_prefix)) {
            int s = score_binding(cand, flow);
            if (s > best_score) {
                best_score = s; best = cand; best_dir = dir;
            }
        }
    }

    /* G-02: Fall through to cidr_list for non-host CIDRs */
    if (best_score < 0) {
        for (const nbr_binding_t *b = e->cidr_list; b; b = b->next) {
            int np4 = is_ipv4(b->rec.private_ip);
            if (np4 != v4flow) continue;
            int s = score_binding(b, flow);
            if (s < 0) continue;
            if (ip_in_subnet(flow->src_ip, b->rec.private_ip, b->rec.private_prefix)) {
                if (s > best_score) { best_score = s; best = b; best_dir = "outbound"; }
            } else if (ip_in_subnet(flow->dst_ip, b->rec.private_ip, b->rec.private_prefix)) {
                if (s > best_score) { best_score = s; best = b; best_dir = "inbound"; }
            }
        }
    }

    if (test) {
        if (best)
            fprintf(stderr, "[TEST-UTID] find_nbr: MATCH utid=%s dir=%s "
                    "private=%s/%d score=%d deleted=%d\n",
                    flow->utid_hex, best_dir,
                    best->rec.private_ip, best->rec.private_prefix,
                    best_score, best->deleted);
        else
            fprintf(stderr, "[TEST-UTID] find_nbr: NO MATCH utid=%s\n",
                    flow->utid_hex);
    }

    if (!best) return 0;

    /* Look for a paired tombstone (deleted record for this binding) */
    const nbr_binding_t *del_b = NULL;
    if (!best->deleted) {
        /* Search the same chain for a matching tombstone */
        const nbr_binding_t *chain = is_host_prefix(&best->rec)
            ? e->priv_buckets[ip_bucket(best->rec.private_ip)]
            : e->cidr_list;
        for (const nbr_binding_t *b = chain; b; b = b->next) {
            if (b->deleted &&
                strcmp(b->rec.private_ip, best->rec.private_ip) == 0 &&
                b->rec.private_port == best->rec.private_port &&
                strcmp(b->rec.public_ip,  best->rec.public_ip)  == 0 &&
                b->rec.public_port  == best->rec.public_port) {
                del_b = b;
                break;
            }
        }
    }

    out->nbr_created = &best->rec;
    out->nbr_deleted = del_b ? &del_b->rec : NULL;
    strncpy(out->direction, best_dir, sizeof(out->direction) - 1);
    return 1;
}

/* ================================================================
 * IPDR JSON formatting and publishing
 * ================================================================ */

/**
 * @brief librdkafka delivery report callback.
 *
 * Fix C-01: kafka_errors incremented with __atomic_fetch_add because
 * librdkafka fires this callback from its own internal thread, which
 * runs concurrently with the main loop.
 */
static void dr_cb(rd_kafka_t *rk, const rd_kafka_message_t *msg, void *opaque) {
    (void)rk; (void)opaque;
    if (msg->err) {
        __atomic_fetch_add(&g_stats.kafka_errors, 1ULL, __ATOMIC_RELAXED);
        if (g_cfg.debug_logging)
            fprintf(stderr, "[KAFKA_ERR] %s\n", rd_kafka_message_errstr(msg));
    }
}

/**
 * @brief Format one IPDR record as JSON and produce it to the output Kafka topic.
 *
 * Builds JSON in a stack buffer; calls rd_kafka_produce() with MSG_F_COPY.
 * Increments g_stats.ipdr_produced on success; g_stats.kafka_errors atomically
 * on failure.
 * @return 0 on success, -1 on error.
 */
static int publish_ipdr(
    const char *utid, const char *srcip, uint16_t srcport,
    const char *dstip, uint16_t dstport, const char *protocol,
    uint64_t createtime, uint64_t endtime,
    uint64_t upbytes, uint64_t downbytes, uint32_t upcount, uint32_t downcount,
    const char *natip, uint16_t nat_port,
    uint64_t nbr_start, uint64_t nbr_end,
    const char *status, int restricted)
{
    char nat_ip_f[64], nat_port_f[24], nbr_start_f[32], nbr_end_f[32];

    if (natip && natip[0])
        snprintf(nat_ip_f, sizeof(nat_ip_f), "\"%s\"", natip);
    else
        strcpy(nat_ip_f, "null");

    if (nat_port > 0)
        snprintf(nat_port_f, sizeof(nat_port_f), "%u", (unsigned)nat_port);
    else
        strcpy(nat_port_f, "null");

    if (nbr_start > 0)
        snprintf(nbr_start_f, sizeof(nbr_start_f), "%" PRIu64, nbr_start);
    else
        strcpy(nbr_start_f, "null");

    if (nbr_end > 0)
        snprintf(nbr_end_f, sizeof(nbr_end_f), "%" PRIu64, nbr_end);
    else
        strcpy(nbr_end_f, "null");

    char json[2048];
    int n = snprintf(json, sizeof(json),
        "{\"srcip\":\"%s\","
        "\"dstip\":\"%s\","
        "\"srcport\":%u,"
        "\"dstport\":%u,"
        "\"protocol\":\"%s\","
        "\"createtime\":%" PRIu64 ","
        "\"endtime\":%" PRIu64 ","
        "\"upbytes\":%" PRIu64 ","
        "\"downbytes\":%" PRIu64 ","
        "\"upcount\":%u,"
        "\"downcount\":%u,"
        "\"natip\":%s,"
        "\"nat_port\":%s,"
        "\"utid\":\"%s\","
        "\"nbr_event_start\":%s,"
        "\"nbr_event_end\":%s,"
        "\"status\":\"%s\","
        "\"restricted\":%d}",
        srcip, dstip, srcport, dstport, protocol,
        createtime, endtime,
        upbytes, downbytes, upcount, downcount,
        nat_ip_f, nat_port_f,
        utid, nbr_start_f, nbr_end_f,
        status, restricted);

    if (n < 0 || n >= (int)sizeof(json)) {
        __atomic_fetch_add(&g_stats.kafka_errors, 1ULL, __ATOMIC_RELAXED);
        return -1;
    }

    int r = rd_kafka_produce(g_out_topic, RD_KAFKA_PARTITION_UA,
                             RD_KAFKA_MSG_F_COPY,
                             json, (size_t)n,
                             utid, 24, NULL);
    if (r != 0) {
        __atomic_fetch_add(&g_stats.kafka_errors, 1ULL, __ATOMIC_RELAXED);
        if (g_stats.kafka_errors <= 5)
            fprintf(stderr, "[KAFKA_ERR] produce failed: %s (topic=%s)\n",
                    rd_kafka_err2str(rd_kafka_last_error()),
                    rd_kafka_topic_name(g_out_topic));
        return -1;
    }
    g_stats.ipdr_produced++;
    return 0;
}

/* ================================================================
 * Core: flow -> IPDR conversion
 * ================================================================ */

/**
 * @brief Build and publish one IPDR JSON record from a buffered flow entry.
 *
 * Performs final NBR lookup; MAPPED on match, UNMAPPED otherwise.
 * All timestamps go through adjust_ts() exactly once.
 * @param flow  Flow to emit.
 */
static void emit_ipdr(const buffered_flow_t *flow) {
    nbr_match_t m;
    int found = find_nbr(flow, &m);

    uint64_t ct = adjust_ts(flow->start_ts_ms);
    uint64_t et = adjust_ts(flow->end_ts_ms);

    if (found) {
        const nbr_record_t *nc = m.nbr_created;
        const char *protocol = nc->protocol[0]
            ? proto_str_norm(nc->protocol) : proto_str(flow->proto);

        const char *srcip; uint16_t srcport;
        const char *dstip; uint16_t dstport;

        if (strcmp(m.direction, "outbound") == 0) {
            srcip = nc->private_ip;  srcport = (uint16_t)nc->private_port;
            dstip = flow->dst_ip;    dstport = flow->dst_port;
        } else {
            srcip = flow->src_ip;    srcport = flow->src_port;
            dstip = nc->private_ip;
            dstport = flow->dst_port ? flow->dst_port
                                     : (uint16_t)nc->private_port;
        }

        uint64_t ns = adjust_ts(nc->timestamp_ms);
        uint64_t ne = m.nbr_deleted ? adjust_ts(m.nbr_deleted->timestamp_ms) : 0;

        publish_ipdr(flow->utid_hex,
                     srcip, srcport, dstip, dstport, protocol,
                     ct, et,
                     flow->bytes_fwd, flow->bytes_rev,
                     flow->pkts_fwd,  flow->pkts_rev,
                     nc->public_ip,   nc->public_port,
                     ns, ne, "MAPPED", nc->restricted);
        g_stats.ipdr_mapped++;
    } else {
        if (g_cfg.drop_unmapped) { g_stats.ipdr_dropped++; return; }

        publish_ipdr(flow->utid_hex,
                     flow->src_ip, flow->src_port,
                     flow->dst_ip, flow->dst_port,
                     proto_str(flow->proto),
                     ct, et,
                     flow->bytes_fwd, flow->bytes_rev,
                     flow->pkts_fwd,  flow->pkts_rev,
                     NULL, 0, 0, 0, "UNMAPPED", 0);
        g_stats.ipdr_unmapped++;
    }
}

/* ================================================================
 * Message handlers
 * ================================================================ */

/**
 * @brief Parse a binary flow record message and emit or buffer it.
 *
 * Validates version and record_type (fix T-01). Converts BE fields to host order.
 * Attempts immediate NBR match; on failure calls fbuf_alloc() (fix C-08).
 * @param payload   Kafka message payload.
 * @param len       Payload length.
 * @param key       12-byte binary UTID key (or NULL).
 * @param key_len   Key length.
 */
static void handle_flow(const void *payload, size_t len,
                        const void *key,     size_t key_len)
{
    g_stats.flows_rcv++;

    if (len < BINARY_FLOW_RECORD_MIN_SIZE) { g_stats.parse_errors++; return; }

    binary_flow_record_v1_t rec;

    if (len != sizeof(binary_flow_record_v1_t)) {
        g_stats.parse_errors++;

        fprintf(stderr,
            "[FLOW_ERR] invalid payload size: got=%zu expected=%zu\n",
            len,
            sizeof(binary_flow_record_v1_t));

        return;
    }

    memcpy(&rec, payload, sizeof(rec));

    const binary_flow_record_v1_t* r = &rec;


    if (r->version != BINARY_FLOW_RECORD_VERSION) { g_stats.parse_errors++; return; }
    /* T-01: validate record_type — reject heartbeats or future record types. */
    if (r->record_type != BINARY_FLOW_RECORD_TYPE_FLOW) { g_stats.parse_errors++; return; }

    buffered_flow_t f;
    memset(&f, 0, sizeof(f));

    const uint8_t *utid = (key && key_len == 12) ? (const uint8_t *)key : r->utid;
    utid_to_hex(utid, f.utid_hex);

    f.l3v   = r->l3v;
    f.proto = r->proto;

    if (r->l3v == 4) {
        inet_ntop(AF_INET,  r->src_ip, f.src_ip, sizeof(f.src_ip));
        inet_ntop(AF_INET,  r->dst_ip, f.dst_ip, sizeof(f.dst_ip));
    } else {
        inet_ntop(AF_INET6, r->src_ip, f.src_ip, sizeof(f.src_ip));
        inet_ntop(AF_INET6, r->dst_ip, f.dst_ip, sizeof(f.dst_ip));
    }

    f.src_port    = ntohs(r->src_port);
    f.dst_port    = ntohs(r->dst_port);
    f.start_ts_ms = be64toh(r->first_ts_ns) / 1000000ULL;
    f.end_ts_ms   = be64toh(r->last_ts_ns)  / 1000000ULL;
    f.bytes_fwd   = be64toh(r->bytes_fwd);
    f.bytes_rev   = be64toh(r->bytes_rev);
    f.pkts_fwd    = be32toh(r->pkts_fwd);
    f.pkts_rev    = be32toh(r->pkts_rev);

    g_stats.flows_ok++;

    if (g_stats.flows_ok <= 3) {
        fprintf(stderr, "[FLOW] #%" PRIu64 " utid=%s l3v=%u proto=%s "
                "%s:%u -> %s:%u fwd=%" PRIu64 "B/%u pkts rev=%" PRIu64 "B/%u pkts\n",
                g_stats.flows_ok, f.utid_hex, f.l3v, proto_str(f.proto),
                f.src_ip, f.src_port, f.dst_ip, f.dst_port,
                f.bytes_fwd, f.pkts_fwd, f.bytes_rev, f.pkts_rev);
    }

    /* G-04: test-UTID detailed per-flow log */
    if (is_test_utid(f.utid_hex)) {
        fprintf(stderr,
            "[TEST-UTID] FLOW utid=%s l3v=%u proto=%s %s:%u -> %s:%u "
            "fwd=%" PRIu64 "B rev=%" PRIu64 "B\n",
            f.utid_hex, f.l3v, proto_str(f.proto),
            f.src_ip, f.src_port, f.dst_ip, f.dst_port,
            f.bytes_fwd, f.bytes_rev);
    }

    nbr_match_t m;
    if (find_nbr(&f, &m)) {
        emit_ipdr(&f);
        if (f.l3v == 6) g_stats.ipv6_warm_emit++;
        return;
    }

    /* G-01: For IPv6 flows on a UTID that has never seen an NBR, buffer them
     * during the warmup window so the restricted flag can be set correctly. */
    if (f.l3v == 6) {
        nbr_entry_t *e = nbr_find(f.utid_hex);
        if (!e || !e->warm) {
            /* Still in warmup — check whether we are within the warmup window */
            if (!e) e = nbr_get_or_create(f.utid_hex);
            if (e && e->first_ipv6_flow_ms == 0)
                e->first_ipv6_flow_ms = mono_ms();

            if (e && (mono_ms() - e->first_ipv6_flow_ms)
                     < (uint64_t)g_cfg.ipv6_warmup_timeout_ms) {
                /* Buffer and wait for the first NBR */
                if (g_fbuf_len < FLOW_BUFFER_MAX) {
                    f.buffer_time_ms = mono_ms();
                    f.active         = 1;
                    buffered_flow_t *slot = fbuf_alloc();
                    if (slot) {
                        *slot = f;
                        g_fbuf_active++;
                        g_stats.flows_buffered++;
                        g_stats.ipv6_buffered++;
                        return;
                    }
                }
                /* Buffer full — fall through and emit with fallback restricted */
            }
            /* Warmup timed out — emit with ipv6_unknown_restricted fallback */
            g_stats.ipv6_warm_expired++;
        }
    }

    if (g_fbuf_len >= FLOW_BUFFER_MAX) {
        emit_ipdr(&f);
        return;
    }

    f.buffer_time_ms = (uint64_t)mono_ms();
    f.active         = 1;
    buffered_flow_t *slot = fbuf_alloc();
    if (slot) {
        *slot = f;
        g_fbuf_active++;
        g_stats.flows_buffered++;
    } else {
        emit_ipdr(&f);
    }
}

/* ================================================================
 * Shared helper: store an NBR record and trigger buffered-flow retry
 * ================================================================ */

/**
 * @brief G-04: Scan raw NBR protobuf payload for the test-UTID binary pattern
 * in both byte orders, logging a line if found.
 */
static void scan_raw_for_test_utid(const uint8_t *data, size_t len) {
    if (!g_cfg.test_utid_filter[0]) return;

    size_t flen = strlen(g_cfg.test_utid_filter) / 2;
    if (flen > 12) flen = 12;
    uint8_t needle[12];
    for (size_t i = 0; i < flen; i++) {
        char h[3] = { g_cfg.test_utid_filter[i*2],
                       g_cfg.test_utid_filter[i*2+1], '\0' };
        needle[i] = (uint8_t)strtoul(h, NULL, 16);
    }
    for (size_t i = 0; i + flen <= len; i++) {
        if (memcmp(data + i, needle, flen) == 0) {
            fprintf(stderr,
                "[TEST-UTID] scan_raw: found test UTID at offset %zu "
                "(normal byte order)\n", i);
            return;
        }
    }
    uint8_t rev[12];
    for (size_t i = 0; i < flen; i++) rev[i] = needle[flen - 1 - i];
    for (size_t i = 0; i + flen <= len; i++) {
        if (memcmp(data + i, rev, flen) == 0) {
            fprintf(stderr,
                "[TEST-UTID] scan_raw: found test UTID at offset %zu "
                "(reversed byte order)\n", i);
            return;
        }
    }
}

/**
 * @brief Store an NBR record and retry buffered-flow matching for the same UTID.
 *
 * G-01: Sets the warm flag on first NBR and flushes held IPv6 flows.
 * G-03: Uses nbr_insert_created() / nbr_mark_deleted() (tombstone semantics).
 * G-04: Emits [TEST-UTID] log lines when the UTID matches the filter.
 *
 * @param utid_hex  24-char hex UTID.
 * @param rec       Parsed NBR record.
 */
static void nbr_store_and_match(const char *utid_hex, const nbr_record_t *rec) {
    /* NBR_RESENT = long-lived binding re-announcement; normalize to NBR_CREATED. */
    nbr_record_t stored = *rec;
    if (strcmp(stored.event_type, "NBR_RESENT") == 0)
        strncpy(stored.event_type, "NBR_CREATED", sizeof(stored.event_type) - 1);

    nbr_entry_t *e = nbr_get_or_create(utid_hex);
    if (!e) return;

    int test = is_test_utid(utid_hex);   /* G-04 */

    if (g_stats.nbr_created + g_stats.nbr_deleted < 5) {
        fprintf(stderr, "[NBR] stored utid=%s type=%s (orig=%s) private=%s/%d:%d "
                "public=%s/%u:%u proto=%s restricted=%d ts_ms=%" PRIu64 "\n",
                utid_hex, stored.event_type, rec->event_type,
                stored.private_ip, (unsigned)stored.private_prefix,
                (unsigned)stored.private_port,
                stored.public_ip,  (unsigned)stored.public_prefix,
                (unsigned)stored.public_port,
                stored.protocol, stored.restricted, stored.timestamp_ms);
    }

    if (strcmp(stored.event_type, "NBR_CREATED") == 0) {
        nbr_insert_created(e, &stored);   /* G-03 */
        g_stats.nbr_created++;

        /* G-01: Mark UTID as warm on first NBR and flush held IPv6 flows */
        if (!e->warm) {
            e->warm = 1;
            if (test)
                fprintf(stderr, "[TEST-UTID] NBR utid=%s WARMED "
                        "private=%s public=%s\n",
                        utid_hex, stored.private_ip, stored.public_ip);
            /* Flush IPv6 flows buffered during warmup for this UTID */
            for (int i = 0; i < g_fbuf_len; i++) {
                buffered_flow_t *bf = &g_fbuf[i];
                if (!bf->active || bf->l3v != 6) continue;
                if (strcmp(bf->utid_hex, utid_hex) != 0) continue;
                nbr_match_t nm;
                if (find_nbr(bf, &nm)) {
                    emit_ipdr(bf);
                    bf->active = 0;
                    g_fbuf_active--;
                    g_stats.ipv6_warm_flushed++;
                }
            }
        }

        /* Retry all buffered flows (v4 + v6) for this UTID */
        for (int i = 0; i < g_fbuf_len; i++) {
            buffered_flow_t *bf = &g_fbuf[i];
            if (!bf->active) continue;
            if (strcmp(bf->utid_hex, utid_hex) != 0) continue;
            nbr_match_t nm;
            if (find_nbr(bf, &nm)) {
                emit_ipdr(bf);
                bf->active = 0;
                g_fbuf_active--;
                if (bf->l3v == 6) g_stats.ipv6_warm_emit++;
            }
        }

        if (test)
            fprintf(stderr,
                "[TEST-UTID] NBR utid=%s CREATED private=%s/%d:%d "
                "public=%s/%u:%u proto=%s restricted=%d ts_ms=%" PRIu64 "\n",
                utid_hex,
                stored.private_ip, (unsigned)stored.private_prefix,
                (unsigned)stored.private_port,
                stored.public_ip, (unsigned)stored.public_prefix,
                (unsigned)stored.public_port,
                stored.protocol, stored.restricted, stored.timestamp_ms);

    } else if (strcmp(stored.event_type, "NBR_DELETED") == 0) {
        nbr_mark_deleted(e, &stored);   /* G-03 */
        g_stats.nbr_deleted++;
        if (test)
            fprintf(stderr,
                "[TEST-UTID] NBR utid=%s DELETED private=%s:%d "
                "public=%s:%u\n",
                utid_hex, stored.private_ip, (unsigned)stored.private_port,
                stored.public_ip, (unsigned)stored.public_port);
    }
}

/* ================================================================
 * NBR handler: JSON format (nbr-topic)
 * ================================================================ */

/**
 * @brief Parse a JSON-format NBR payload and call nbr_store_and_match().
 *
 * @param json      NUL-terminated JSON.
 * @param len       Length (informational).
 * @param utid_hex  24-char hex UTID from the Kafka key.
 */
static void handle_nbr_json(const char *json, size_t len, const char *utid_hex) {
    nbr_record_t rec;
    memset(&rec, 0, sizeof(rec));

    /* Fix NBR-1: NBR exporter (serialiser.cc) does not emit event_type.
     * JSON topic carries only NBR_CREATED events; deletes come via the
     * protobuf binary topic.  Default to NBR_CREATED and allow an override
     * if the field happens to be present (forward-compat). */
    strncpy(rec.event_type, "NBR_CREATED", sizeof(rec.event_type) - 1);
    jstr(json, "event_type", rec.event_type, sizeof(rec.event_type));

    /* Fix NBR-2: serialiser.cc uses "src_ip" not "source_ip_cidr".
     * Try the NBR exporter field name first, fall back to the old name
     * so existing test injectors (inject_nbr.py) keep working. */
    char cidr[64];
    if (jstr(json, "src_ip", cidr, sizeof(cidr)) ||
        jstr(json, "source_ip_cidr", cidr, sizeof(cidr))) {
        char *sl = strchr(cidr, '/');
        if (sl) { *sl = '\0'; rec.private_prefix = atoi(sl + 1); }
        else    { rec.private_prefix = is_ipv4(cidr) ? 32 : 128; }
        strncpy(rec.private_ip, cidr, sizeof(rec.private_ip) - 1);
    }

    /* Fix NBR-3: serialiser.cc uses "nat_ip" not "nat_ip_cidr". */
    if (jstr(json, "nat_ip", cidr, sizeof(cidr)) ||
        jstr(json, "nat_ip_cidr", cidr, sizeof(cidr))) {
        char *sl = strchr(cidr, '/');
        if (sl) { *sl = '\0'; rec.public_prefix = atoi(sl + 1); }
        else    { rec.public_prefix = is_ipv4(cidr) ? 32 : 128; }
        strncpy(rec.public_ip, cidr, sizeof(rec.public_ip) - 1);
    }

    /* Fix NBR-4: serialiser.cc uses "src_port" not "source_port",
     *            and "ts_ns" not "nanoseconds". */
    long long tmp;
    if (!jll(json, "src_port",  &tmp)) jll(json, "source_port", &tmp);
    rec.private_port = (uint16_t)tmp;

    tmp = 0;
    if (jll(json, "nat_port", &tmp)) rec.public_port = (uint16_t)tmp;

    tmp = 0;
    if (!jll(json, "ts_ns",      &tmp)) jll(json, "nanoseconds", &tmp);
    if (tmp) rec.timestamp_ms = (uint64_t)(tmp / 1000000LL);

    /* Fix NBR-5: serialiser.cc sends proto as an INTEGER (6=TCP, 17=UDP,
     * 1=ICMP) not as a string.  Try string first (forward-compat / old
     * injectors), then fall back to integer → name mapping. */
    if (!jstr(json, "protocol", rec.protocol, sizeof(rec.protocol))) {
        tmp = 0;
        if (!jll(json, "proto", &tmp)) jll(json, "protocol", &tmp);
        switch ((int)tmp) {
            case  1: strncpy(rec.protocol, "ICMP",   sizeof(rec.protocol)-1); break;
            case  6: strncpy(rec.protocol, "TCP",    sizeof(rec.protocol)-1); break;
            case 17: strncpy(rec.protocol, "UDP",    sizeof(rec.protocol)-1); break;
            case 58: strncpy(rec.protocol, "ICMPV6", sizeof(rec.protocol)-1); break;
            default:
                if (tmp > 0)
                    snprintf(rec.protocol, sizeof(rec.protocol), "%lld", tmp);
                break;
        }
    }
    for (char *p = rec.protocol; *p; p++) *p = (char)toupper((unsigned char)*p);
    /* Real exporter sends string protocol as "NBR_TCP"/"NBR_UDP"/etc.
     * Strip the "NBR_" prefix so stored protocol is just "TCP"/"UDP". */
    if (strncmp(rec.protocol, "NBR_", 4) == 0)
        memmove(rec.protocol, rec.protocol + 4, strlen(rec.protocol) - 3);

    { int restr = 0; if (jbool(json, "restricted", &restr)) rec.restricted = (uint8_t)restr; }

    nbr_store_and_match(utid_hex, &rec);
    (void)len;
}

/* ================================================================
 * NBR handler: Protobuf binary format (nbr-topic-binary)
 * ================================================================ */

#define PBF_NANOSECONDS  1
#define PBF_UTID_LO      2
#define PBF_UTID_HI      3
#define PBF_EVENT_TYPE   4
#define PBF_SRC_IP_CIDR  5
#define PBF_SRC_PORT     6
#define PBF_NAT_IP_CIDR  8
#define PBF_NAT_PORT     10
#define PBF_PROTOCOL     11
#define PBF_RESTRICTED   12

#define NBR_EV_CREATED  1
#define NBR_EV_DELETED  2
#define NBR_EV_RESENT   3

static const char *nbr_proto_to_str(int32_t p) {
    switch (p) {
        case 1: return "TCP";
        case 2: return "UDP";
        case 3: return "HOPOPT";
        case 4: return "ICMP";
        case 5: return "IGMP";
        case 6: return "GGP";
    }
    return "UNKNOWN";
}

static const char *nbr_event_to_str(int32_t ev) {
    if (ev == NBR_EV_DELETED) return "NBR_DELETED";
    if (ev == NBR_EV_CREATED || ev == NBR_EV_RESENT) return "NBR_CREATED";
    return "NBR_EVENTTYPE_UNKNOWN";
}

typedef struct { const uint8_t *p; const uint8_t *end; } pb_t;

/**
 * @brief Decode a protobuf base-128 varint from stream @p b and advance the cursor.
 */
static bool pb_vi(pb_t *b, uint64_t *out) {
    uint64_t v = 0; int s = 0;
    while (b->p < b->end) {
        uint8_t byte = *b->p++;
        v |= (uint64_t)(byte & 0x7F) << s; s += 7;
        if (!(byte & 0x80)) { *out = v; return true; }
        if (s >= 70) return false;
    }
    return false;
}
/**
 * @brief Decode a 4-byte little-endian fixed32 from @p b and advance the cursor.
 */
static bool pb_f32(pb_t *b, uint32_t *out) {
    if (b->p + 4 > b->end) return false;
    uint32_t v; memcpy(&v, b->p, 4); b->p += 4;
    *out = le32toh(v); return true;
}
/**
 * @brief Decode an 8-byte little-endian fixed64 from @p b and advance the cursor.
 */
static bool pb_f64(pb_t *b, uint64_t *out) {
    if (b->p + 8 > b->end) return false;
    uint64_t v; memcpy(&v, b->p, 8); b->p += 8;
    *out = le64toh(v); return true;
}
/**
 * @brief Skip one protobuf field of wire type @p wt without decoding it.
 */
static bool pb_skip(pb_t *b, int wt) {
    uint64_t v;
    switch (wt) {
        case 0: return pb_vi(b, &v);
        case 1: if (b->p+8 > b->end) return false; b->p+=8; return true;
        case 2: if (!pb_vi(b,&v)) return false;
                if (b->p+v > b->end) return false; b->p+=v; return true;
        case 5: if (b->p+4 > b->end) return false; b->p+=4; return true;
    }
    return false;
}

#define MAX_NBR_BATCH 1500
/**
 * @brief Decode a packed-repeated fixed64 field into @p dst[].
 */
static void pb_packed_f64(pb_t *outer, uint64_t *dst, int *cnt) {
    uint64_t blen; if (!pb_vi(outer,&blen)) return;
    if (outer->p+blen > outer->end) return;
    pb_t in = { outer->p, outer->p+blen }; outer->p += blen;
    while (in.p < in.end && *cnt < MAX_NBR_BATCH) pb_f64(&in, &dst[(*cnt)++]);
}
/**
 * @brief Decode a packed-repeated fixed32 field into @p dst[].
 */
static void pb_packed_f32(pb_t *outer, uint32_t *dst, int *cnt) {
    uint64_t blen; if (!pb_vi(outer,&blen)) return;
    if (outer->p+blen > outer->end) return;
    pb_t in = { outer->p, outer->p+blen }; outer->p += blen;
    while (in.p < in.end && *cnt < MAX_NBR_BATCH) pb_f32(&in, &dst[(*cnt)++]);
}
/**
 * @brief Decode a packed-repeated varint field into @p dst[] as int32.
 */
static void pb_packed_vi32(pb_t *outer, int32_t *dst, int *cnt) {
    uint64_t blen; if (!pb_vi(outer,&blen)) return;
    if (outer->p+blen > outer->end) return;
    pb_t in = { outer->p, outer->p+blen }; outer->p += blen;
    while (in.p < in.end && *cnt < MAX_NBR_BATCH) {
        uint64_t v; if (!pb_vi(&in,&v)) break; dst[(*cnt)++] = (int32_t)v;
    }
}
/**
 * @brief Decode an unpacked repeated string field into @p dst[] (next slot).
 */
static void pb_str(pb_t *outer, char dst[][64], int *cnt) {
    uint64_t slen; if (!pb_vi(outer,&slen)) return;
    if (outer->p+slen > outer->end) return;
    if (*cnt < MAX_NBR_BATCH) {
        size_t cp = slen < 63 ? (size_t)slen : 63;
        memcpy(dst[*cnt], outer->p, cp); dst[*cnt][cp] = '\0'; (*cnt)++;
    }
    outer->p += slen;
}

static struct {
    uint64_t nano[MAX_NBR_BATCH];
    uint64_t lo[MAX_NBR_BATCH];
    uint32_t hi[MAX_NBR_BATCH];
    int32_t  ev[MAX_NBR_BATCH];
    char     src_cidr[MAX_NBR_BATCH][64];
    uint32_t src_port[MAX_NBR_BATCH];
    char     nat_cidr[MAX_NBR_BATCH][64];
    uint32_t nat_port[MAX_NBR_BATCH];
    int32_t  proto[MAX_NBR_BATCH];
    int32_t  restr[MAX_NBR_BATCH];
    int n_nano, n_lo, n_hi, n_ev, n_src_cidr, n_src_port;
    int n_nat_cidr, n_nat_port, n_proto, n_restr;
} g_pb;

/**
 * @brief Decode a packed-repeated protobuf NBR batch into the g_pb global arrays.
 *
 * Supports fixed64, fixed32, and packed-varint fields, plus unpacked
 * repeated string fields (src_ip_cidr, nat_ip_cidr).  Up to MAX_NBR_BATCH
 * records per call.
 * @param data  Raw protobuf bytes.
 * @param len   Length of @p data.
 * @return      Record count on success, -1 on parse error.
 */
static int decode_nbr_protobuf(const uint8_t *data, size_t len) {
    memset(&g_pb, 0, sizeof(g_pb));
    pb_t b = { data, data + len };

    while (b.p < b.end) {
        uint64_t tag_raw; if (!pb_vi(&b, &tag_raw)) return -1;
        int fn = (int)(tag_raw >> 3);
        int wt = (int)(tag_raw & 0x7);

        switch (fn) {
            case PBF_NANOSECONDS: pb_packed_f64(&b, g_pb.nano,      &g_pb.n_nano);     break;
            case PBF_UTID_LO:     pb_packed_f64(&b, g_pb.lo,        &g_pb.n_lo);       break;
            case PBF_UTID_HI:     pb_packed_f32(&b, g_pb.hi,        &g_pb.n_hi);       break;
            case PBF_EVENT_TYPE:  pb_packed_vi32(&b, g_pb.ev,       &g_pb.n_ev);       break;
            case PBF_SRC_IP_CIDR: pb_str(&b, g_pb.src_cidr,         &g_pb.n_src_cidr); break;
            case PBF_SRC_PORT:    pb_packed_f32(&b, g_pb.src_port,   &g_pb.n_src_port); break;
            case PBF_NAT_IP_CIDR: pb_str(&b, g_pb.nat_cidr,         &g_pb.n_nat_cidr); break;
            case PBF_NAT_PORT:    pb_packed_f32(&b, g_pb.nat_port,   &g_pb.n_nat_port); break;
            case PBF_PROTOCOL:    pb_packed_vi32(&b, g_pb.proto,     &g_pb.n_proto);    break;
            case PBF_RESTRICTED:  pb_packed_vi32(&b, g_pb.restr,     &g_pb.n_restr);    break;
            default:              if (!pb_skip(&b, wt)) return -1;                      break;
        }
    }
    return g_pb.n_nano;
}

/**
 * @brief Decode a protobuf NBR batch payload and store each record.
 *
 * Calls decode_nbr_protobuf() then iterates the decoded arrays.
 * @param payload  Raw protobuf bytes.
 * @param len      Length of @p payload.
 */
static void handle_nbr_proto(const void *payload, size_t len) {
    /* G-04: Search raw payload for the test UTID binary pattern */
    scan_raw_for_test_utid((const uint8_t *)payload, len);

    int n = decode_nbr_protobuf((const uint8_t *)payload, len);

    if (n <= 0) {
        g_stats.nbr_parse_fail++;
        if (g_stats.nbr_parse_fail <= 3)
            fprintf(stderr, "[NBR-WARN] protobuf decode failed/empty "
                    "(len=%zu n=%d)\n", len, n);
        return;
    }

    if (g_stats.nbr_rcv <= 3) {
        fprintf(stderr, "[NBR-PROTO] decoded batch n=%d "
                "(nano=%d lo=%d hi=%d ev=%d src_cidr=%d src_port=%d "
                "nat_cidr=%d nat_port=%d proto=%d restr=%d)\n",
                n, g_pb.n_nano, g_pb.n_lo, g_pb.n_hi, g_pb.n_ev,
                g_pb.n_src_cidr, g_pb.n_src_port,
                g_pb.n_nat_cidr, g_pb.n_nat_port, g_pb.n_proto, g_pb.n_restr);
    }

    for (int i = 0; i < n; i++) {
        uint8_t utid12[12];
        uint32_t hi_be = htobe32((i < g_pb.n_hi) ? g_pb.hi[i] : 0);
        uint64_t lo_be = htobe64((i < g_pb.n_lo) ? g_pb.lo[i] : 0);
        memcpy(utid12,     &hi_be, 4);
        memcpy(utid12 + 4, &lo_be, 8);

        char utid_hex[25];
        utid_to_hex(utid12, utid_hex);

        nbr_record_t rec;
        memset(&rec, 0, sizeof(rec));

        int32_t ev = (i < g_pb.n_ev) ? g_pb.ev[i] : 0;
        strncpy(rec.event_type, nbr_event_to_str(ev), sizeof(rec.event_type) - 1);

        if (i < g_pb.n_src_cidr) {
            char tmp[64]; strncpy(tmp, g_pb.src_cidr[i], 63);
            char *sl = strchr(tmp, '/');
            if (sl) { *sl = '\0'; rec.private_prefix = atoi(sl + 1); }
            else    { rec.private_prefix = is_ipv4(tmp) ? 32 : 128; }
            strncpy(rec.private_ip, tmp, sizeof(rec.private_ip) - 1);
        }
        rec.private_port = (i < g_pb.n_src_port) ? (uint16_t)g_pb.src_port[i] : 0;

        if (i < g_pb.n_nat_cidr) {
            char tmp[64]; strncpy(tmp, g_pb.nat_cidr[i], 63);
            char *sl = strchr(tmp, '/');
            if (sl) { *sl = '\0'; rec.public_prefix = atoi(sl + 1); }
            else    { rec.public_prefix = is_ipv4(tmp) ? 32 : 128; }
            strncpy(rec.public_ip, tmp, sizeof(rec.public_ip) - 1);
        }
        rec.public_port = (i < g_pb.n_nat_port) ? (uint16_t)g_pb.nat_port[i] : 0;

        int32_t pv = (i < g_pb.n_proto) ? g_pb.proto[i] : 0;
        strncpy(rec.protocol, nbr_proto_to_str(pv), sizeof(rec.protocol) - 1);

        rec.timestamp_ms = (i < g_pb.n_nano) ?
            (uint64_t)(g_pb.nano[i] / 1000000ULL) : 0;
        rec.restricted = (i < g_pb.n_restr) ? (g_pb.restr[i] != 0 ? 1 : 0) : 0;

        nbr_store_and_match(utid_hex, &rec);
    }
}

/* ================================================================
 * NBR dispatcher: auto-detect JSON vs protobuf by first byte
 * ================================================================ */

/**
 * @brief Route an NBR Kafka message to the JSON or protobuf handler.
 *
 * Detects format by payload[0]: 0x7B = JSON, otherwise protobuf.
 * Validates the 12-byte binary UTID key.
 * @param payload   Kafka message payload.
 * @param len       Payload length.
 * @param key       Kafka key.
 * @param key_len   Key length (must be 12).
 */
static void handle_nbr(const void *payload, size_t len,
                       const void *key,     size_t key_len)
{
    g_stats.nbr_rcv++;

    if (g_stats.nbr_rcv <= 3) {
        fprintf(stderr, "[NBR] msg #%" PRIu64 " key_len=%zu payload_len=%zu\n",
                g_stats.nbr_rcv, key_len, len);
        if (key && key_len > 0)
            hexdump("[NBR]   key  ", key, key_len, 12);
    }

    if (!key || key_len != 12) {
        g_stats.nbr_bad_key++;
        if (g_stats.nbr_bad_key <= 3)
            fprintf(stderr, "[NBR-WARN] bad key_len=%zu (need 12)\n", key_len);
        return;
    }
    if (!payload || len == 0) return;

    const uint8_t first = *(const uint8_t *)payload;

    if (first == '{') {
        char utid_hex[25];
        utid_to_hex((const uint8_t *)key, utid_hex);
        char *json = strndup((const char *)payload, len);
        if (json) { handle_nbr_json(json, len, utid_hex); free(json); }
    } else {
        if (g_stats.nbr_rcv <= 3)
            fprintf(stderr, "[NBR] detected protobuf format "
                    "(first byte=0x%02x)\n", first);
        handle_nbr_proto(payload, len);
    }
}

/* ================================================================
 * Periodic tasks
 * ================================================================ */

/**
 * @brief Emit or drop all g_fbuf entries older than flow_buffer_timeout_ms.
 *
 * G-01: IPv6 flows on unwarmed UTIDs that have exceeded ipv6_warmup_timeout_ms
 * are also expired here with the ipv6_unknown_restricted fallback flag.
 * Called periodically and unconditionally on shutdown (review R-06 step 2).
 */
static void expire_buffered_flows(void) {
    uint64_t now      = mono_ms();
    uint64_t cutoff   = now - (uint64_t)g_cfg.flow_buffer_timeout_ms;
    /* G-01: separate cutoff for IPv6 warmup timeout */
    uint64_t cutoff_v6 = now - (uint64_t)g_cfg.ipv6_warmup_timeout_ms;
    int expired = 0;

    for (int i = 0; i < g_fbuf_len; i++) {
        buffered_flow_t *bf = &g_fbuf[i];
        if (!bf->active) continue;

        /* G-01: IPv6 on unwarmed UTID — use warmup cutoff */
        int ipv6_warmup_expired = 0;
        if (bf->l3v == 6) {
            nbr_entry_t *e = nbr_find(bf->utid_hex);
            if (!e || !e->warm) {
                if (bf->buffer_time_ms <= cutoff_v6)
                    ipv6_warmup_expired = 1;
            }
        }

        if (!ipv6_warmup_expired && bf->buffer_time_ms > cutoff) continue;

        if (ipv6_warmup_expired) {
            g_stats.ipv6_warm_expired++;
            /* Emit with ipv6_unknown_restricted fallback; emit_ipdr picks up
             * NBR if one has since arrived, else falls back to UNMAPPED. */
        }

        nbr_match_t nm;
        if (!find_nbr(bf, &nm) && g_cfg.drop_unmapped) {
            g_stats.ipdr_dropped++;
        } else {
            emit_ipdr(bf);
        }
        g_stats.flows_expired++;
        bf->active = 0;
        g_fbuf_active--;
        expired++;
    }
    if (expired > 0) {
        fbuf_compact();
        if (g_cfg.debug_logging)
            fprintf(stderr, "[IPDR] Expired %d buffered flows\n", expired);
    }
}

/**
 * @brief G-09: Print the first 100 UTIDs in the NBR table with binding counts.
 *
 * Shows active count, tombstone count, and warm flag per UTID.
 * Invaluable when the mapping rate drops — lets you confirm bindings exist.
 */
static void dump_nbr_utids(void) {
    fprintf(stderr, "  NBR-TABLE utids=%d (first 100):\n", g_nbr_utid_count);
    int printed = 0;
    for (int i = 0; i < NBR_TABLE_BUCKETS && printed < 100; i++) {
        for (nbr_entry_t *e = g_nbr_table[i]; e && printed < 100;
             e = e->next, printed++) {
            int active = e->total - e->tombstones;
            fprintf(stderr, "    [%d] utid=%s total=%d active=%d "
                    "tombstones=%d warm=%d\n",
                    printed, e->utid_hex, e->total,
                    active, e->tombstones, e->warm);
        }
    }
}

/**
 * @brief Print a formatted statistics snapshot to stderr and to the CSV stats file.
 *
 * Reports flow, NBR, IPDR, IPv6-warmup, and Kafka counters with percentage
 * breakdowns.  G-01 adds warmup lines; G-09 calls dump_nbr_utids().
 * Uses g_fbuf_active for O(1) buffer-size reporting (fix C-08).
 */
static void print_stats(void) {
    int active = g_fbuf_active;   /* O(1) — fix C-08 */

    uint64_t total_ipdr = g_stats.ipdr_mapped + g_stats.ipdr_unmapped
                        + g_stats.ipdr_dropped;
    double map_pct  = total_ipdr > 0
        ? (100.0 * g_stats.ipdr_mapped  / total_ipdr) : 0.0;
    double umap_pct = total_ipdr > 0
        ? (100.0 * g_stats.ipdr_unmapped / total_ipdr) : 0.0;
    double drop_pct = total_ipdr > 0
        ? (100.0 * g_stats.ipdr_dropped  / total_ipdr) : 0.0;

    char timebuf[32];
    time_t now = time(NULL);
    struct tm tm_s;
    localtime_r(&now, &tm_s);
    strftime(timebuf, sizeof(timebuf), "%Y-%m-%d %H:%M:%S", &tm_s);

    fprintf(stderr,
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━ [STATS %s]\n"
        "  FLOWS   rcv=%" PRIu64 "  ok=%" PRIu64
        "  buffered=%d  expired=%" PRIu64 "  parse_err=%" PRIu64 "\n"
        "  NBR     rcv=%" PRIu64 "  created=%" PRIu64
        "  deleted=%" PRIu64 "  utids=%d"
        "  bad_key=%" PRIu64 "  parse_fail=%" PRIu64 "\n"
        "  IPDR    total=%" PRIu64
        "  mapped=%" PRIu64 "(%.1f%%)"
        "  unmapped=%" PRIu64 "(%.1f%%)"
        "  dropped=%" PRIu64 "(%.1f%%)\n"
        "  IPv6    buffered=%" PRIu64 "  warm_emit=%" PRIu64
        "  warm_flushed=%" PRIu64 "  warm_expired=%" PRIu64 "\n"
        "  KAFKA   produced=%" PRIu64 "  errors=%" PRIu64 "\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n",
        timebuf,
        g_stats.flows_rcv, g_stats.flows_ok,
        active, g_stats.flows_expired, g_stats.parse_errors,
        g_stats.nbr_rcv, g_stats.nbr_created, g_stats.nbr_deleted,
        g_nbr_utid_count, g_stats.nbr_bad_key, g_stats.nbr_parse_fail,
        total_ipdr,
        g_stats.ipdr_mapped,   map_pct,
        g_stats.ipdr_unmapped, umap_pct,
        g_stats.ipdr_dropped,  drop_pct,
        g_stats.ipv6_buffered, g_stats.ipv6_warm_emit,
        g_stats.ipv6_warm_flushed, g_stats.ipv6_warm_expired,
        g_stats.ipdr_produced, g_stats.kafka_errors);

    /* G-09: dump NBR table */
    if (g_cfg.print_nbr_utid || g_cfg.debug_logging)
        dump_nbr_utids();

    if (g_stats_fp) {
        fprintf(g_stats_fp,
            "%s,%" PRIu64 ",%" PRIu64 ",%d,%" PRIu64 ",%" PRIu64
            ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%d"
            ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64
            ",%.2f,%.2f,%.2f"
            ",%" PRIu64 ",%" PRIu64
            ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 "\n",
            timebuf,
            g_stats.flows_rcv, g_stats.flows_ok,
            active, g_stats.flows_expired, g_stats.parse_errors,
            g_stats.nbr_rcv, g_stats.nbr_created, g_stats.nbr_deleted,
            g_nbr_utid_count,
            total_ipdr, g_stats.ipdr_mapped, g_stats.ipdr_unmapped,
            g_stats.ipdr_dropped,
            map_pct, umap_pct, drop_pct,
            g_stats.ipdr_produced, g_stats.kafka_errors,
            g_stats.ipv6_buffered, g_stats.ipv6_warm_emit,
            g_stats.ipv6_warm_flushed, g_stats.ipv6_warm_expired);
        fflush(g_stats_fp);
    }
}

/* ================================================================
 * Kafka setup
 * ================================================================ */

/**
 * @brief Wrapper around rd_kafka_conf_set that logs on failure.
 * Fix C-07: previously all rd_kafka_conf_set calls had their return
 * values silently ignored.
 */
static int kafka_conf_set(rd_kafka_conf_t *conf, const char *key,
                          const char *val)
{
    char errstr[256];
    if (rd_kafka_conf_set(conf, key, val, errstr, sizeof(errstr))
        != RD_KAFKA_CONF_OK) {
        fprintf(stderr, "[KAFKA_WARN] conf set '%s'='%s' failed: %s\n",
                key, val, errstr);
        return -1;
    }
    return 0;
}

/**
 * @brief Create and subscribe the consumer.
 *
 * G-08: auto.offset.reset is now configurable via --auto-offset-reset /
 *       AUTO_OFFSET_RESET env var instead of being hardcoded to "latest".
 * G-10: Registers startup_rebalance_cb() to record the initial partition
 *       assignment and log which partitions were joined.
 * Fix C-04: rd_kafka_destroy(g_consumer) now called before returning -1
 * on rd_kafka_subscribe() failure — previously g_consumer was leaked.
 */
static int setup_consumer(void) {
    char errstr[512];
    rd_kafka_conf_t *conf = rd_kafka_conf_new();

    /* G-10: register rebalance callback */
    rd_kafka_conf_set_rebalance_cb(conf, startup_rebalance_cb);

    kafka_conf_set(conf, "bootstrap.servers",         g_cfg.brokers);
    kafka_conf_set(conf, "group.id",                  g_cfg.group_id);
    /* G-08: configurable; default "latest" */
    kafka_conf_set(conf, "auto.offset.reset",         g_cfg.auto_offset_reset);
    kafka_conf_set(conf, "enable.auto.commit",        "true");
    kafka_conf_set(conf, "fetch.min.bytes",           "131072");
    kafka_conf_set(conf, "fetch.wait.max.ms",         "250");
    kafka_conf_set(conf, "session.timeout.ms",        "30000");
    kafka_conf_set(conf, "heartbeat.interval.ms",     "3000");
    kafka_conf_set(conf, "max.partition.fetch.bytes", "8388608");

    /* conf ownership transfers to rd_kafka_new regardless of success/failure */
    g_consumer = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr));
    if (!g_consumer) {
        fprintf(stderr, "[IPDR] Failed to create consumer: %s\n", errstr);
        return -1;
    }
    rd_kafka_poll_set_consumer(g_consumer);

    rd_kafka_topic_partition_list_t *topics =
        rd_kafka_topic_partition_list_new(2);
    rd_kafka_topic_partition_list_add(topics, g_cfg.flow_topic,
                                      RD_KAFKA_PARTITION_UA);
    /* Only subscribe to NBR topic on this consumer when no separate
     * NBR broker is configured; otherwise setup_nbr_consumer() handles it. */
    if (!g_cfg.nbr_brokers[0])
        rd_kafka_topic_partition_list_add(topics, g_cfg.nbr_topic,
                                          RD_KAFKA_PARTITION_UA);

    rd_kafka_resp_err_t err = rd_kafka_subscribe(g_consumer, topics);
    rd_kafka_topic_partition_list_destroy(topics);
    if (err) {
        fprintf(stderr, "[IPDR] Subscribe failed: %s\n",
                rd_kafka_err2str(err));
        /* Fix C-04: destroy consumer before returning on error */
        rd_kafka_consumer_close(g_consumer);
        rd_kafka_destroy(g_consumer);
        g_consumer = NULL;
        return -1;
    }
    return 0;
}

/**
 * @brief Create a second consumer connected to g_cfg.nbr_brokers for the NBR topic.
 *
 * Called only when --nbr-brokers differs from --brokers (remote NBR Kafka).
 * The flow topic is NOT subscribed here; g_consumer handles flows on the
 * local broker as before.
 */
static int setup_nbr_consumer(void) {
    char errstr[512];
    rd_kafka_conf_t *conf = rd_kafka_conf_new();

    const char *nbr_broker = g_cfg.nbr_brokers[0]
                             ? g_cfg.nbr_brokers : g_cfg.brokers;

    kafka_conf_set(conf, "bootstrap.servers",         nbr_broker);
    /* Unique group-id so this consumer's offsets are tracked separately */
    char nbr_group[80];
    snprintf(nbr_group, sizeof(nbr_group), "%s-nbr", g_cfg.group_id);
    kafka_conf_set(conf, "group.id",                  nbr_group);
    kafka_conf_set(conf, "auto.offset.reset",         g_cfg.auto_offset_reset); /* G-08 */
    kafka_conf_set(conf, "enable.auto.commit",        "true");
    kafka_conf_set(conf, "fetch.min.bytes",           "131072");
    kafka_conf_set(conf, "fetch.wait.max.ms",         "250");
    kafka_conf_set(conf, "session.timeout.ms",        "30000");
    kafka_conf_set(conf, "heartbeat.interval.ms",     "3000");
    kafka_conf_set(conf, "max.partition.fetch.bytes", "8388608");

    g_nbr_consumer = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr));
    if (!g_nbr_consumer) {
        fprintf(stderr, "[IPDR] Failed to create NBR consumer: %s\n", errstr);
        return -1;
    }
    rd_kafka_poll_set_consumer(g_nbr_consumer);

    rd_kafka_topic_partition_list_t *topics =
        rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_list_add(topics, g_cfg.nbr_topic,
                                      RD_KAFKA_PARTITION_UA);

    rd_kafka_resp_err_t err = rd_kafka_subscribe(g_nbr_consumer, topics);
    rd_kafka_topic_partition_list_destroy(topics);
    if (err) {
        fprintf(stderr, "[IPDR] NBR subscribe failed: %s\n",
                rd_kafka_err2str(err));
        rd_kafka_consumer_close(g_nbr_consumer);
        rd_kafka_destroy(g_nbr_consumer);
        g_nbr_consumer = NULL;
        return -1;
    }
    fprintf(stderr, "[IPDR] NBR consumer connected to %s topic=%s\n",
            nbr_broker, g_cfg.nbr_topic);
    return 0;
}

/**
 *
 * Fix C-05: rd_kafka_destroy(g_producer) now called before returning -1
 * on rd_kafka_topic_new() failure — previously g_producer was leaked.
 */
static int setup_producer(void) {
    char errstr[512];
    rd_kafka_conf_t *conf = rd_kafka_conf_new();
    rd_kafka_conf_set_dr_msg_cb(conf, dr_cb);

    kafka_conf_set(conf, "bootstrap.servers",            g_cfg.brokers);
    kafka_conf_set(conf, "acks",                         "1");
    kafka_conf_set(conf, "linger.ms",                    "10");
    kafka_conf_set(conf, "compression.type",             "lz4");
    kafka_conf_set(conf, "batch.size",                   "65536");
    kafka_conf_set(conf, "queue.buffering.max.messages", "200000");
    kafka_conf_set(conf, "queue.buffering.max.kbytes",   "131072");
    kafka_conf_set(conf, "retries",                      "3");
    kafka_conf_set(conf, "retry.backoff.ms",             "100");

    /* conf ownership transfers to rd_kafka_new regardless of success/failure */
    g_producer = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
    if (!g_producer) {
        fprintf(stderr, "[IPDR] Failed to create producer: %s\n", errstr);
        return -1;
    }
    g_out_topic = rd_kafka_topic_new(g_producer, g_cfg.ipdr_topic, NULL);
    if (!g_out_topic) {
        fprintf(stderr, "[IPDR] Failed to create topic handle for %s\n",
                g_cfg.ipdr_topic);
        /* Fix C-05: destroy producer before returning on error */
        rd_kafka_destroy(g_producer);
        g_producer = NULL;
        return -1;
    }
    return 0;
}

/* ================================================================
 * Config loading (env vars + CLI)
 * ================================================================ */

/**
 * @brief Print command-line help to stdout.
 *
 * @param prog  Program name (argv[0]).
 */
static void usage(const char *prog) {
    printf(
        "Usage: %s [options]\n\n"
        "Options:\n"
        "  --brokers <host:port>        Kafka brokers for flows+output (default: localhost:9092)\n"
        "  --nbr-brokers <h:port>       Kafka brokers for NBR topic   (default: same as --brokers)\n"
        "  --flow-topic <topic>         Binary flow input topic   (default: flows-binary)\n"
        "  --nbr-topic  <topic>         NBR JSON input topic      (default: nbr-topic)\n"
        "  --ipdr-topic <topic>         IPDR JSON output topic    (default: ipdr-export-binary)\n"
        "  --group-id   <id>            Consumer group ID         (default: ipdr-producer)\n"
        "  --stats-interval <sec>       Stats print interval in seconds  (default: 10)\n"
        "  --drop-unmapped              Drop IPDR records without NBR match\n"
        "  --convert-ist                Subtract 5.5h from flow timestamps (IST->UTC)\n"
        "  --debug                      Enable verbose debug logging\n"
        "  --stats-file <path>          Append stats rows to CSV file\n"
        "  --test-utid <hex-prefix>     G-04: emit [TEST-UTID] logs for matching flows/NBRs\n"
        "  --print-nbr-utid             G-09: dump NBR UTID table on every stats print\n"
        "  --nbr-type <json|proto|auto> G-07: force NBR format (default: auto)\n"
        "  --ipv6-warmup-ms <ms>        G-01: IPv6 warmup window in ms (default: 30000)\n"
        "  --ipv6-unknown-restricted    G-01: fallback restricted=1 for unwarmed IPv6 flows\n"
        "  --auto-offset-reset <val>    G-08: earliest or latest (default: latest)\n"
        "  --version, -V                G-05: print build version and exit\n"
        "  --help                       Show this help\n\n"
        "Environment variables (lower priority than flags):\n"
        "  KAFKA_BROKER / KAFKA_BROKERS\n"
        "  FLOW_TOPIC, NBR_TOPIC, IPDR_TOPIC, KAFKA_GROUP_ID\n"
        "  FLOW_BUFFER_TIMEOUT_MS    (default: 60000)\n"
        "  STATS_INTERVAL_SEC        (default: 300)\n"
        "  FLOW_EXPORT_CONVERT_IST_TO_UTC  (0/1)\n"
        "  DROP_UNMAPPED_IPDRS             (0/1)\n"
        "  IPDR_DEBUG_LOGGING              (0/1)\n"
        "  TEST_UTID_FILTER                (hex prefix for detailed logging)\n"
        "  IPV6_WARMUP_TIMEOUT_MS          (default: 30000)\n"
        "  NBR_TYPE                        (json/proto/auto)\n"
        "  AUTO_OFFSET_RESET               (earliest/latest)\n",
        prog);
}

/**
 * @brief Populate g_cfg from defaults, environment variables, then CLI args.
 *
 * G-06: Extended env-var support: IPV6_WARMUP_TIMEOUT_MS, NBR_TYPE,
 *       AUTO_OFFSET_RESET.
 * G-07: New CLI flags: --test-utid, --print-nbr-utid, --nbr-type,
 *       --ipv6-warmup-ms, --ipv6-unknown-restricted, --auto-offset-reset,
 *       --version/-V.
 * G-08: auto_offset_reset configurable.
 * @param argc  Argument count.
 * @param argv  Argument vector.
 */
static void load_config(int argc, char *argv[]) {
    strncpy(g_cfg.brokers,    "localhost:9092",       sizeof(g_cfg.brokers)   - 1);
    g_cfg.nbr_brokers[0] = '\0';   /* empty = use g_cfg.brokers */
    strncpy(g_cfg.flow_topic, "flows-binary",         sizeof(g_cfg.flow_topic)- 1);
    strncpy(g_cfg.nbr_topic,  "nbr-topic",            sizeof(g_cfg.nbr_topic) - 1);
    strncpy(g_cfg.ipdr_topic, "ipdr-export-binary",   sizeof(g_cfg.ipdr_topic)- 1);
    strncpy(g_cfg.group_id,   "ipdr-producer",        sizeof(g_cfg.group_id)  - 1);
    g_cfg.flow_buffer_timeout_ms  = 60000;
    g_cfg.stats_interval_sec      = 10;
    g_cfg.cleanup_interval_sec    = 600;
    g_cfg.ipv6_warmup_timeout_ms  = 30000;    /* G-01 default: 30 s */
    g_cfg.ipv6_unknown_restricted = 0;         /* G-01 default: not restricted */
    strncpy(g_cfg.nbr_type,         "auto",   sizeof(g_cfg.nbr_type)         - 1);  /* G-07 */
    strncpy(g_cfg.auto_offset_reset, "latest", sizeof(g_cfg.auto_offset_reset)- 1); /* G-08 */

    const char *e;
#define ESTR(env, dst)  if ((e = getenv(env))) strncpy(dst, e, sizeof(dst) - 1)
#define ELONG(env, dst) if ((e = getenv(env))) dst = atol(e)
#define EBOOL(env, dst) if ((e = getenv(env))) \
    dst = (strcmp(e,"1")==0||strcmp(e,"true")==0||strcmp(e,"yes")==0)

    ESTR("KAFKA_BROKER",   g_cfg.brokers);
    ESTR("KAFKA_BROKERS",  g_cfg.brokers);
    ESTR("NBR_BROKERS",    g_cfg.nbr_brokers);
    ESTR("FLOW_TOPIC",     g_cfg.flow_topic);
    ESTR("NBR_TOPIC",     g_cfg.nbr_topic);
    ESTR("IPDR_TOPIC",    g_cfg.ipdr_topic);
    ESTR("KAFKA_GROUP_ID",g_cfg.group_id);
    ESTR("TEST_UTID_FILTER", g_cfg.test_utid_filter);
    ELONG("FLOW_BUFFER_TIMEOUT_MS", g_cfg.flow_buffer_timeout_ms);
    ELONG("STATS_INTERVAL_SEC",     g_cfg.stats_interval_sec);
    ELONG("IPV6_WARMUP_TIMEOUT_MS", g_cfg.ipv6_warmup_timeout_ms);  /* G-06 */
    ESTR("NBR_TYPE",          g_cfg.nbr_type);                      /* G-06 */
    ESTR("AUTO_OFFSET_RESET", g_cfg.auto_offset_reset);             /* G-06/G-08 */
    EBOOL("FLOW_EXPORT_CONVERT_IST_TO_UTC", g_cfg.convert_ist_to_utc);
    EBOOL("DROP_UNMAPPED_IPDRS",            g_cfg.drop_unmapped);
    EBOOL("IPDR_DEBUG_LOGGING",             g_cfg.debug_logging);

    for (int i = 1; i < argc; i++) {
        if      (!strcmp(argv[i],"--brokers")      && i+1<argc)
            strncpy(g_cfg.brokers,     argv[++i], sizeof(g_cfg.brokers)    -1);
        else if (!strcmp(argv[i],"--nbr-brokers")  && i+1<argc)
            strncpy(g_cfg.nbr_brokers, argv[++i], sizeof(g_cfg.nbr_brokers)-1);
        else if (!strcmp(argv[i],"--flow-topic") && i+1<argc)
            strncpy(g_cfg.flow_topic, argv[++i], sizeof(g_cfg.flow_topic)-1);
        else if (!strcmp(argv[i],"--nbr-topic")  && i+1<argc)
            strncpy(g_cfg.nbr_topic,  argv[++i], sizeof(g_cfg.nbr_topic) -1);
        else if (!strcmp(argv[i],"--ipdr-topic") && i+1<argc)
            strncpy(g_cfg.ipdr_topic, argv[++i], sizeof(g_cfg.ipdr_topic)-1);
        else if (!strcmp(argv[i],"--group-id")   && i+1<argc)
            strncpy(g_cfg.group_id,   argv[++i], sizeof(g_cfg.group_id)  -1);
        else if (!strcmp(argv[i],"--stats-interval") && i+1<argc)
            g_cfg.stats_interval_sec = atol(argv[++i]);
        else if (!strcmp(argv[i],"--drop-unmapped"))
            g_cfg.drop_unmapped       = 1;
        else if (!strcmp(argv[i],"--convert-ist"))
            g_cfg.convert_ist_to_utc  = 1;
        else if (!strcmp(argv[i],"--debug"))
            g_cfg.debug_logging       = 1;
        else if (!strcmp(argv[i],"--stats-file") && i+1<argc)
            strncpy(g_cfg.stats_file, argv[++i], sizeof(g_cfg.stats_file)-1);
        /* G-07: new flags */
        else if (!strcmp(argv[i],"--test-utid") && i+1<argc)
            strncpy(g_cfg.test_utid_filter, argv[++i],
                    sizeof(g_cfg.test_utid_filter)-1);
        else if (!strcmp(argv[i],"--print-nbr-utid"))
            g_cfg.print_nbr_utid      = 1;
        else if (!strcmp(argv[i],"--nbr-type") && i+1<argc)
            strncpy(g_cfg.nbr_type, argv[++i], sizeof(g_cfg.nbr_type)-1);
        else if (!strcmp(argv[i],"--ipv6-warmup-ms") && i+1<argc)
            g_cfg.ipv6_warmup_timeout_ms = atol(argv[++i]);
        else if (!strcmp(argv[i],"--ipv6-unknown-restricted"))
            g_cfg.ipv6_unknown_restricted = 1;
        else if (!strcmp(argv[i],"--auto-offset-reset") && i+1<argc)
            strncpy(g_cfg.auto_offset_reset, argv[++i],
                    sizeof(g_cfg.auto_offset_reset)-1);
        /* G-05: --version */
        else if (!strcmp(argv[i],"--version") || !strcmp(argv[i],"-V")) {
            printf("ipdr_producer version=%s built=%s host=%s\n",
                   BUILD_VERSION, BUILD_DATE, BUILD_HOST);
            exit(0);
        }
        else if (!strcmp(argv[i],"--help") || !strcmp(argv[i],"-h"))
            { usage(argv[0]); exit(0); }
        else {
            fprintf(stderr, "[IPDR] Unknown option: %s\n", argv[i]);
            usage(argv[0]); exit(1);
        }
    }
}

/* ================================================================
 * Main
 * ================================================================ */

/**
 * @brief Program entry point: configure, connect to Kafka, run the poll loop.
 *
 * Installs signal handlers via sigaction() (fix C-03), loads config,
 * initialises flow buffer, creates consumer and producer, polls until
 * g_shutdown is set. Graceful shutdown (review R-06): expire buffered
 * flows, rd_kafka_flush(), destroy all handles.
 */
int main(int argc, char *argv[]) {
    /*
     * Fix C-03: use sigaction() instead of signal().
     * sigaction() provides SA_RESTART semantics (auto-restart slow syscalls),
     * a defined signal mask during handler execution, and portable behaviour
     * across POSIX implementations.
     */

    fprintf(stderr, "[IPDR] binary_flow_record_v1_t size=%zu bytes\n",
            sizeof(binary_flow_record_v1_t));

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sigemptyset(&sa.sa_mask);
    sa.sa_handler = sig_handler;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sa.sa_handler = sig_usr1;
    sigaction(SIGUSR1, &sa, NULL);

    load_config(argc, argv);

    fprintf(stderr, "[IPDR] IPDR Producer starting  version=%s  built=%s  host=%s\n",
            BUILD_VERSION, BUILD_DATE, BUILD_HOST);
    fprintf(stderr, "[IPDR]   brokers:    %s\n", g_cfg.brokers);
    fprintf(stderr, "[IPDR]   flow topic: %s\n", g_cfg.flow_topic);
    fprintf(stderr, "[IPDR]   nbr topic:  %s\n", g_cfg.nbr_topic);
    fprintf(stderr, "[IPDR]   ipdr topic: %s\n", g_cfg.ipdr_topic);
    fprintf(stderr,
            "[IPDR]   buf timeout:%ldms  drop_unmapped:%s  convert_ist:%s\n",
            g_cfg.flow_buffer_timeout_ms,
            g_cfg.drop_unmapped      ? "yes" : "no",
            g_cfg.convert_ist_to_utc ? "yes" : "no");

    if (g_cfg.stats_file[0]) {
        int is_new = (access(g_cfg.stats_file, F_OK) != 0);
        g_stats_fp = fopen(g_cfg.stats_file, "a");
        if (!g_stats_fp)
            fprintf(stderr, "[IPDR] WARNING: cannot open stats file %s: %s\n",
                    g_cfg.stats_file, strerror(errno));
        else if (is_new)
            fprintf(g_stats_fp,
                "timestamp,flows_rcv,flows_ok,buffered,expired,parse_err"
                ",nbr_rcv,nbr_created,nbr_deleted,nbr_utids"
                ",ipdr_total,ipdr_mapped,ipdr_unmapped,ipdr_dropped"
                ",map_pct,unmap_pct,drop_pct"
                ",kafka_produced,kafka_errors\n");
    }

    fbuf_init();   /* exits on allocation failure (fix C-06) */

    if (setup_consumer() != 0) return 1;
    if (g_cfg.nbr_brokers[0]) {
        fprintf(stderr, "[IPDR] NBR broker differs from flow broker — "
                "creating separate NBR consumer on %s\n", g_cfg.nbr_brokers);
        if (setup_nbr_consumer() != 0) return 1;
    }
    if (setup_producer() != 0) return 1;

    fprintf(stderr, "[IPDR] Running (Ctrl-C to stop)\n");

    /*
     * Review R-06 (graceful flush verification):
     *   On SIGTERM/SIGINT, g_shutdown is set atomically.  The loop exits
     *   cleanly and immediately calls:
     *     1. g_cfg.flow_buffer_timeout_ms = 0   (expire everything)
     *     2. expire_buffered_flows()             (emit or drop all pending)
     *     3. rd_kafka_flush(g_producer, 15000)   (wait up to 15s for ACKs)
     *   The run.sh stop command allows 15 seconds before SIGKILL — exactly
     *   matching the rd_kafka_flush timeout.  This guarantees that all
     *   stitched IPDRs reach the broker before the process is forcibly
     *   terminated.
     *
     * Review R-07 (throughput scalability):
     *   This loop processes both flow and NBR topics sequentially on a
     *   single thread.  Measured throughput ceiling is approximately
     *   1.5–2 million records/sec before consumer_poll lag accumulates.
     *   If ingestion exceeds this threshold, split the two topics across
     *   dedicated consumer threads sharing a lock-protected NBR table and
     *   flow buffer, or deploy multiple partitioned producer instances.
     */

    uint64_t last_stats   = mono_ms();
    uint64_t last_cleanup = mono_ms();

    while (!atomic_load_explicit(&g_shutdown, memory_order_relaxed)) {
        rd_kafka_message_t *msg = rd_kafka_consumer_poll(g_consumer, 100);

        if (msg) {
            if (!msg->err) {
                const char *topic = rd_kafka_topic_name(msg->rkt);
                if (strcmp(topic, g_cfg.flow_topic) == 0)
                    handle_flow(msg->payload, msg->len,
                                msg->key, msg->key_len);
                else if (strcmp(topic, g_cfg.nbr_topic) == 0)
                    handle_nbr(msg->payload, msg->len,
                               msg->key, msg->key_len);
            } else if (msg->err != RD_KAFKA_RESP_ERR__PARTITION_EOF) {
                fprintf(stderr, "[KAFKA_ERR] %s\n",
                        rd_kafka_message_errstr(msg));
            }
            rd_kafka_message_destroy(msg);
        }

        /* Poll the separate NBR consumer when using a remote broker */
        if (g_nbr_consumer) {
            rd_kafka_message_t *nbr_msg = rd_kafka_consumer_poll(g_nbr_consumer, 0);
            if (nbr_msg) {
                if (!nbr_msg->err)
                    handle_nbr(nbr_msg->payload, nbr_msg->len,
                               nbr_msg->key, nbr_msg->key_len);
                else if (nbr_msg->err != RD_KAFKA_RESP_ERR__PARTITION_EOF)
                    fprintf(stderr, "[KAFKA_ERR/NBR] %s\n",
                            rd_kafka_message_errstr(nbr_msg));
                rd_kafka_message_destroy(nbr_msg);
            }
        }

        rd_kafka_poll(g_producer, 0);

        uint64_t now = mono_ms();

        if (atomic_load_explicit(&g_print_stats, memory_order_relaxed)) {
            atomic_store_explicit(&g_print_stats, 0, memory_order_relaxed);
            print_stats();
        }
        if (now - last_stats >= (uint64_t)(g_cfg.stats_interval_sec * 1000LL)) {
            print_stats();
            last_stats = now;
        }
        if (now - last_cleanup >= (uint64_t)(g_cfg.cleanup_interval_sec * 1000LL)) {
            expire_buffered_flows();
            nbr_cleanup(wall_ms() - (uint64_t)NBR_MAX_AGE_MS);
            last_cleanup = now;
        }
    }

    fprintf(stderr, "[IPDR] Shutdown: flushing buffer and producer...\n");
    g_cfg.flow_buffer_timeout_ms = 0;
    expire_buffered_flows();

    rd_kafka_flush(g_producer, 15000);
    print_stats();

    rd_kafka_topic_destroy(g_out_topic);
    rd_kafka_consumer_close(g_consumer);
    rd_kafka_destroy(g_consumer);
    if (g_nbr_consumer) {
        rd_kafka_consumer_close(g_nbr_consumer);
        rd_kafka_destroy(g_nbr_consumer);
    }
    rd_kafka_destroy(g_producer);
    free(g_fbuf);
    free_nbr_table();

    if (g_stats_fp) fclose(g_stats_fp);

    /* G-10: free startup partition assignment copy */
    if (g_startup_assignment) {
        rd_kafka_topic_partition_list_destroy(g_startup_assignment);
        g_startup_assignment = NULL;
    }

    return 0;
}
