#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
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
#include "nbr_exporter.pb-c.h"

/* Build-time version stamps, injected via -DBUILD_VERSION etc. from the
 * Makefile. Defaults let the file still compile if those are missing. */
#ifndef BUILD_VERSION
#define BUILD_VERSION "dev"
#endif
#ifndef BUILD_DATE
#define BUILD_DATE "unknown"
#endif
#ifndef BUILD_HOST
#define BUILD_HOST "unknown"
#endif

/* ================================================================
 * Configuration
 * ================================================================ */

#define IST_TO_UTC_OFFSET_MS  (19800LL * 1000LL)   /* 5.5 hours in ms */
#define NBR_TABLE_BUCKETS     16384                /* global UTID hash buckets */
#define UTID_PRIV_BUCKETS     1024                 /* per-UTID priv-ip hash buckets */
#define MAX_NBR_PER_UTID      100000
#define FLOW_BUFFER_INITIAL   8192
#define FLOW_BUFFER_MAX       500000
#define NBR_MAX_AGE_MS        (3600LL * 1000LL)            /* 1 hour: drop idle CREATEDs */
#define NBR_TOMBSTONE_AGE_MS  (5LL * 60 * 1000)            /* 5 min: drop tombstones */

static struct {
    char  brokers[256];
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
    int   print_nbr_utid;
    char  test_utid_filter[25];
    char  stats_file[256];
    char  nbr_type[16];     /* "proto" (default), "json", or empty (auto-detect) */
    char  auto_offset_reset[16]; /* "latest" (default) or "earliest" */
    long  ipv6_warmup_timeout_ms;   /* per-UTID warmup wait for IPv6 flows */
    int   ipv6_unknown_restricted;  /* fallback restricted value if UTID never warms */
} g_cfg;

static FILE *g_stats_fp = NULL;

/* ================================================================
 * NBR hash table
 * ================================================================ */

typedef struct nbr_entry {
    char              utid_hex[25];
    nbr_binding_t    *priv_buckets[UTID_PRIV_BUCKETS]; /* hash(priv_ip)  */
    nbr_binding_t    *cidr_list;                       /* non-host CIDRs */
    int               count;        /* total bindings (incl. tombstones) */
    int               tombstones;   /* bindings with deleted_ts_ms != 0   */
    uint8_t           warm;         /* 1 once any NBR seen for this UTID  */
    uint8_t           restricted;   /* last-known per-UTID restricted flag */
    struct nbr_entry *next;
} nbr_entry_t;

static nbr_entry_t *g_nbr_table[NBR_TABLE_BUCKETS];
static int          g_nbr_utid_count = 0;
static uint64_t     g_nbr_evicted_overflow = 0;

/* ================================================================
 * Flow buffer
 * ================================================================ */

static buffered_flow_t *g_fbuf      = NULL;
static int              g_fbuf_len  = 0;
static int              g_fbuf_cap  = 0;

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
    uint64_t nbr_bad_key;      /* key missing or not 12 bytes */
    uint64_t nbr_parse_fail;   /* JSON field extraction failed */
    uint64_t ipdr_mapped;
    uint64_t ipdr_unmapped;
    uint64_t ipdr_dropped;
    uint64_t ipdr_produced;
    uint64_t ipv6_warm_emit;     /* IPv6 flows emitted via warm cache */
    uint64_t ipv6_buffered;      /* IPv6 flows held for warmup */
    uint64_t ipv6_warm_flushed;  /* IPv6 flows flushed when UTID warmed */
    uint64_t ipv6_warm_expired;  /* IPv6 flows that timed out without warmup */
    uint64_t parse_errors;
    uint64_t kafka_errors;
} g_stats;

/* ================================================================
 * Kafka handles
 * ================================================================ */

static volatile int     g_shutdown   = 0;
static volatile int     g_print_stats = 0;
static rd_kafka_t      *g_consumer  = NULL;
static rd_kafka_t      *g_producer  = NULL;
static rd_kafka_topic_t *g_out_topic = NULL;

/* Captured assignment from rebalance callback (used during startup). */
static rd_kafka_topic_partition_list_t *g_startup_assignment  = NULL;
static volatile int                     g_assignment_received = 0;

/* ================================================================
 * Signal handler
 * ================================================================ */

static void sig_handler(int sig)  { (void)sig; g_shutdown = 1; }
static void sig_usr1(int sig)     { (void)sig; g_print_stats = 1; }

/* ================================================================
 * Time helpers
 * ================================================================ */

static int64_t mono_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int64_t wall_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int64_t adjust_ts(int64_t ts_ms) {
    if (g_cfg.convert_ist_to_utc && ts_ms > IST_TO_UTC_OFFSET_MS)
        return ts_ms - IST_TO_UTC_OFFSET_MS;
    return ts_ms;
}

/* ================================================================
 * Utility
 * ================================================================ */

static int utid_match_filter(const char *utid_hex) {
    if (!g_cfg.test_utid_filter[0]) return 0;
    return strncmp(utid_hex, g_cfg.test_utid_filter,
                   strlen(g_cfg.test_utid_filter)) == 0;
}

static void utid_to_hex(const uint8_t *utid, char *out) {
    for (int i = 0; i < 12; i++)
        snprintf(out + i * 2, 3, "%02x", utid[i]);
    out[24] = '\0';
}

/* Dump up to 'maxbytes' bytes in xxd-style rows (16 bytes per row) */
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

static uint32_t fnv1a(const char *s) {
    uint32_t h = 2166136261u;
    while (*s) { h ^= (uint8_t)*s++; h *= 16777619u; }
    return h;
}

static const char *proto_str(uint8_t p) {
    switch (p) {
        case 1:  return "ICMP";
        case 6:  return "TCP";
        case 17: return "UDP";
        case 58: return "ICMPv6";
        default: break;
    }
    static char buf[16];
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

static int is_ipv4(const char *ip) {
    struct in_addr a;
    return inet_pton(AF_INET, ip, &a) == 1;
}

static int ipv4_in_subnet(const char *ip, const char *net, int prefix) {
    struct in_addr a, n;
    if (inet_pton(AF_INET, ip, &a) != 1) return 0;
    if (inet_pton(AF_INET, net, &n) != 1) return 0;
    if (prefix <= 0) return 1;
    if (prefix >= 32) return a.s_addr == n.s_addr;
    uint32_t mask = htonl(~((1u << (32 - prefix)) - 1));
    return (a.s_addr & mask) == (n.s_addr & mask);
}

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

static int ip_in_subnet(const char *ip, const char *net, int prefix) {
    if (is_ipv4(ip) && is_ipv4(net)) return ipv4_in_subnet(ip, net, prefix);
    return ipv6_in_subnet(ip, net, prefix);
}

/* ================================================================
 * Minimal JSON field extraction (no external deps)
 * ================================================================ */

static int base64_decode(const char *in, uint8_t *out, size_t outsz) {
    /* Minimal base64 lookup */
    static const uint8_t b64map[256] = {
        ['A']=0,['B']=1,['C']=2,['D']=3,['E']=4,['F']=5,['G']=6,['H']=7,
        ['I']=8,['J']=9,['K']=10,['L']=11,['M']=12,['N']=13,['O']=14,['P']=15,
        ['Q']=16,['R']=17,['S']=18,['T']=19,['U']=20,['V']=21,['W']=22,['X']=23,
        ['Y']=24,['Z']=25,['a']=26,['b']=27,['c']=28,['d']=29,['e']=30,['f']=31,
        ['g']=32,['h']=33,['i']=34,['j']=35,['k']=36,['l']=37,['m']=38,['n']=39,
        ['o']=40,['p']=41,['q']=42,['r']=43,['s']=44,['t']=45,['u']=46,['v']=47,
        ['w']=48,['x']=49,['y']=50,['z']=51,['0']=52,['1']=53,['2']=54,['3']=55,
        ['4']=56,['5']=57,['6']=58,['7']=59,['8']=60,['9']=61,['+']=62,['/']=63,
    };
    size_t ilen = strlen(in);
    size_t i = 0, o = 0;
    while (i + 3 < ilen && o + 3 < outsz) {
        uint32_t v = ((uint32_t)b64map[(uint8_t)in[i]] << 18) |
                     ((uint32_t)b64map[(uint8_t)in[i+1]] << 12) |
                     ((uint32_t)b64map[(uint8_t)in[i+2]] << 6) |
                     ((uint32_t)b64map[(uint8_t)in[i+3]]);
        out[o++] = (v >> 16) & 0xFF;
        out[o++] = (v >> 8) & 0xFF;
        out[o++] = v & 0xFF;
        i += 4;
    }
    return (int)o;
}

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

static int is_host_prefix(int prefix, const char *ip) {
    if (prefix <= 0) return 0;
    return is_ipv4(ip) ? (prefix == 32) : (prefix == 128);
}

static uint32_t priv_bucket_idx(const char *priv_ip) {
    return fnv1a(priv_ip) & (UTID_PRIV_BUCKETS - 1);
}

static nbr_entry_t *nbr_get_or_create(const char *utid_hex) {
    uint32_t idx = fnv1a(utid_hex) & (NBR_TABLE_BUCKETS - 1);
    for (nbr_entry_t *e = g_nbr_table[idx]; e; e = e->next)
        if (strcmp(e->utid_hex, utid_hex) == 0) return e;

    nbr_entry_t *e = calloc(1, sizeof(nbr_entry_t));
    if (!e) return NULL;
    strncpy(e->utid_hex, utid_hex, 24);
    e->next          = g_nbr_table[idx];
    g_nbr_table[idx] = e;
    g_nbr_utid_count++;
    return e;
}

static nbr_entry_t *nbr_find(const char *utid_hex) {
    uint32_t idx = fnv1a(utid_hex) & (NBR_TABLE_BUCKETS - 1);
    for (nbr_entry_t *e = g_nbr_table[idx]; e; e = e->next)
        if (strcmp(e->utid_hex, utid_hex) == 0) return e;
    return NULL;
}

/* Match a stored binding to a NAT-binding tuple. */
static int binding_tuple_eq(const nbr_binding_t *b, const nbr_record_t *r) {
    if (strcmp(b->private_ip, r->private_ip) != 0) return 0;
    if (b->private_port != r->private_port)        return 0;
    if (strcmp(b->public_ip, r->public_ip) != 0)   return 0;
    if (b->public_port != r->public_port)          return 0;
    if (r->protocol[0] && b->protocol[0] &&
        strcasecmp(b->protocol, r->protocol) != 0) return 0;
    return 1;
}

/* Look up an existing binding by full tuple within a UTID. */
static nbr_binding_t *nbr_lookup_tuple(nbr_entry_t *e, const nbr_record_t *r) {
    if (is_host_prefix(r->private_prefix, r->private_ip)) {
        nbr_binding_t *chain = e->priv_buckets[priv_bucket_idx(r->private_ip)];
        for (nbr_binding_t *b = chain; b; b = b->next)
            if (binding_tuple_eq(b, r)) return b;
    } else {
        for (nbr_binding_t *b = e->cidr_list; b; b = b->next)
            if (binding_tuple_eq(b, r)) return b;
    }
    return NULL;
}

/* Sweep all tombstones from a UTID; returns number freed. */
static int nbr_sweep_tombstones(nbr_entry_t *e, int64_t cutoff_ms) {
    int freed = 0;
    for (int i = 0; i < UTID_PRIV_BUCKETS; i++) {
        nbr_binding_t **pp = &e->priv_buckets[i];
        while (*pp) {
            nbr_binding_t *b = *pp;
            if (b->deleted_ts_ms != 0 && b->deleted_ts_ms <= cutoff_ms) {
                *pp = b->next;
                free(b);
                e->count--; e->tombstones--; freed++;
            } else {
                pp = &b->next;
            }
        }
    }
    {
        nbr_binding_t **pp = &e->cidr_list;
        while (*pp) {
            nbr_binding_t *b = *pp;
            if (b->deleted_ts_ms != 0 && b->deleted_ts_ms <= cutoff_ms) {
                *pp = b->next;
                free(b);
                e->count--; e->tombstones--; freed++;
            } else {
                pp = &b->next;
            }
        }
    }
    return freed;
}

/* Drop all CREATEDs older than cutoff with no recent traffic — best-effort
 * memory cap. We do not track per-binding last-match, so we use created_ts. */
static int nbr_drop_old_created(nbr_entry_t *e, int64_t cutoff_ms) {
    int freed = 0;
    for (int i = 0; i < UTID_PRIV_BUCKETS; i++) {
        nbr_binding_t **pp = &e->priv_buckets[i];
        while (*pp) {
            nbr_binding_t *b = *pp;
            if (b->deleted_ts_ms == 0 && b->created_ts_ms < cutoff_ms) {
                *pp = b->next;
                free(b);
                e->count--; freed++;
            } else {
                pp = &b->next;
            }
        }
    }
    {
        nbr_binding_t **pp = &e->cidr_list;
        while (*pp) {
            nbr_binding_t *b = *pp;
            if (b->deleted_ts_ms == 0 && b->created_ts_ms < cutoff_ms) {
                *pp = b->next;
                free(b);
                e->count--; freed++;
            } else {
                pp = &b->next;
            }
        }
    }
    return freed;
}

/* Insert a NEW binding (NBR_CREATED). If the same tuple already exists, the
 * existing entry is refreshed (clears tombstone, updates created_ts_ms). */
static nbr_binding_t *nbr_insert_created(nbr_entry_t *e, const nbr_record_t *r) {
    nbr_binding_t *b = nbr_lookup_tuple(e, r);
    if (b) {
        if (b->deleted_ts_ms != 0) { b->deleted_ts_ms = 0; e->tombstones--; }
        b->created_ts_ms = r->timestamp_ms;
        b->restricted    = r->restricted;
        return b;
    }

    /* Cap pressure: first sweep stale tombstones, then drop oldest CREATEDs. */
    if (e->count >= MAX_NBR_PER_UTID) {
        nbr_sweep_tombstones(e, INT64_MAX);
    }
    if (e->count >= MAX_NBR_PER_UTID) {
        int64_t cutoff = wall_ms() - (NBR_MAX_AGE_MS / 2);
        nbr_drop_old_created(e, cutoff);
    }
    if (e->count >= MAX_NBR_PER_UTID) {
        g_nbr_evicted_overflow++;
        return NULL;  /* reject — table genuinely full */
    }

    b = calloc(1, sizeof(nbr_binding_t));
    if (!b) return NULL;
    strncpy(b->private_ip, r->private_ip, sizeof(b->private_ip) - 1);
    b->private_prefix = r->private_prefix;
    b->private_port   = r->private_port;
    strncpy(b->public_ip,  r->public_ip,  sizeof(b->public_ip)  - 1);
    b->public_prefix  = r->public_prefix;
    b->public_port    = r->public_port;
    strncpy(b->protocol,   r->protocol,   sizeof(b->protocol)   - 1);
    b->created_ts_ms  = r->timestamp_ms;
    b->deleted_ts_ms  = 0;
    b->restricted     = r->restricted;

    if (is_host_prefix(r->private_prefix, r->private_ip)) {
        uint32_t idx = priv_bucket_idx(r->private_ip);
        b->next = e->priv_buckets[idx];
        e->priv_buckets[idx] = b;
    } else {
        b->next = e->cidr_list;
        e->cidr_list = b;
    }
    e->count++;
    return b;
}

/* Mark a binding tombstoned (NBR_DELETED). Returns 1 if applied. */
static int nbr_mark_deleted(nbr_entry_t *e, const nbr_record_t *r) {
    nbr_binding_t *b = nbr_lookup_tuple(e, r);
    if (!b) return 0;
    if (b->deleted_ts_ms == 0) {
        b->deleted_ts_ms = r->timestamp_ms ? r->timestamp_ms : wall_ms();
        e->tombstones++;
    }
    return 1;
}

static void nbr_cleanup(int64_t now_ms) {
    int removed_utids = 0;
    int64_t tomb_cutoff    = now_ms - NBR_TOMBSTONE_AGE_MS;
    int64_t created_cutoff = now_ms - NBR_MAX_AGE_MS;

    for (int i = 0; i < NBR_TABLE_BUCKETS; i++) {
        nbr_entry_t **pp = &g_nbr_table[i];
        while (*pp) {
            nbr_entry_t *e = *pp;
            nbr_sweep_tombstones(e, tomb_cutoff);
            nbr_drop_old_created(e, created_cutoff);

            if (e->count == 0) {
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
        fprintf(stderr, "[IPDR] NBR cleanup removed %d stale UTID entries\n", removed_utids);
}

/* ================================================================
 * Flow buffer operations
 * ================================================================ */

static void fbuf_init(void) {
    g_fbuf_cap = FLOW_BUFFER_INITIAL;
    g_fbuf     = calloc(g_fbuf_cap, sizeof(buffered_flow_t));
}

static void fbuf_compact(void) {
    int j = 0;
    for (int i = 0; i < g_fbuf_len; i++)
        if (g_fbuf[i].active) g_fbuf[j++] = g_fbuf[i];
    g_fbuf_len = j;
}

static buffered_flow_t *fbuf_alloc(void) {
    /* Compact when > 30% inactive */
    int active = 0;
    for (int i = 0; i < g_fbuf_len; i++) if (g_fbuf[i].active) active++;
    if (active < g_fbuf_len * 7 / 10) fbuf_compact();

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

/* Score a candidate binding for a given flow side. Higher = better.
 * Tombstoned bindings are eligible (better than no match) but rank below active. */
static int score_binding(const nbr_binding_t *b, uint16_t flow_port,
                         uint8_t flow_proto)
{
    int score = 1;
    if (b->private_port == (int)flow_port)            score += 4;
    const char *fp = proto_str(flow_proto);
    if (b->protocol[0] && strcasecmp(b->protocol, fp) == 0) score += 2;
    if (b->deleted_ts_ms == 0)                        score += 8; /* prefer active */
    return score;
}

/* Pick best binding from a chain whose private_ip exactly equals match_ip. */
static const nbr_binding_t *pick_best_in_chain(const nbr_binding_t *chain,
                                               const char *match_ip,
                                               uint16_t flow_port,
                                               uint8_t flow_proto)
{
    const nbr_binding_t *best = NULL;
    int best_score = -1;
    for (const nbr_binding_t *b = chain; b; b = b->next) {
        if (strcmp(b->private_ip, match_ip) != 0) continue;
        int s = score_binding(b, flow_port, flow_proto);
        if (s > best_score) { best = b; best_score = s; }
    }
    return best;
}

static int find_nbr(const buffered_flow_t *flow, nbr_match_t *out) {
    int filt = utid_match_filter(flow->utid_hex);
    nbr_entry_t *e = nbr_find(flow->utid_hex);
    if (!e || e->count == 0) {
        if (filt)
            fprintf(stderr, "[TEST-UTID] find_nbr: NO NBR ENTRIES for utid=%s "
                    "flow=%s:%u -> %s:%u proto=%s\n",
                    flow->utid_hex, flow->src_ip, flow->src_port,
                    flow->dst_ip, flow->dst_port, proto_str(flow->proto));
        return 0;
    }

    /* Outbound: flow.src_ip == binding.private_ip (host match, O(1)) */
    const nbr_binding_t *cand = pick_best_in_chain(
        e->priv_buckets[priv_bucket_idx(flow->src_ip)],
        flow->src_ip, flow->src_port, flow->proto);
    if (cand) {
        out->binding = cand;
        strcpy(out->direction, "outbound");
        if (filt)
            fprintf(stderr, "[TEST-UTID] find_nbr: MATCH outbound utid=%s "
                    "flow_src=%s:%u proto=%s nbr_priv=%s:%d pub=%s:%d "
                    "tombstoned=%d\n",
                    flow->utid_hex, flow->src_ip, flow->src_port,
                    proto_str(flow->proto),
                    cand->private_ip, cand->private_port,
                    cand->public_ip,  cand->public_port,
                    cand->deleted_ts_ms != 0);
        return 1;
    }

    /* Inbound: flow.dst_ip == binding.private_ip */
    cand = pick_best_in_chain(
        e->priv_buckets[priv_bucket_idx(flow->dst_ip)],
        flow->dst_ip, flow->dst_port, flow->proto);
    if (cand) {
        out->binding = cand;
        strcpy(out->direction, "inbound");
        if (filt)
            fprintf(stderr, "[TEST-UTID] find_nbr: MATCH inbound utid=%s "
                    "flow_dst=%s:%u proto=%s nbr_priv=%s:%d pub=%s:%d "
                    "tombstoned=%d\n",
                    flow->utid_hex, flow->dst_ip, flow->dst_port,
                    proto_str(flow->proto),
                    cand->private_ip, cand->private_port,
                    cand->public_ip,  cand->public_port,
                    cand->deleted_ts_ms != 0);
        return 1;
    }

    /* CIDR fallback: non-/32 (or /128) bindings, scanned linearly. */
    for (const nbr_binding_t *b = e->cidr_list; b; b = b->next) {
        if (ip_in_subnet(flow->src_ip, b->private_ip, b->private_prefix)) {
            out->binding = b;
            strcpy(out->direction, "outbound");
            return 1;
        }
        if (ip_in_subnet(flow->dst_ip, b->private_ip, b->private_prefix)) {
            out->binding = b;
            strcpy(out->direction, "inbound");
            return 1;
        }
    }

    if (filt) {
        int active = e->count - e->tombstones;
        fprintf(stderr, "[TEST-UTID] find_nbr: NO MATCH utid=%s "
                "flow=%s:%u -> %s:%u proto=%s "
                "(utid bindings: total=%d active=%d tombstones=%d cidr=%s)\n",
                flow->utid_hex, flow->src_ip, flow->src_port,
                flow->dst_ip, flow->dst_port, proto_str(flow->proto),
                e->count, active, e->tombstones,
                e->cidr_list ? "yes" : "no");
        /* dump up to 6 bindings from the priv-ip buckets that *could* match */
        int dumped = 0;
        for (int i = 0; i < UTID_PRIV_BUCKETS && dumped < 6; i++) {
            for (nbr_binding_t *b = e->priv_buckets[i]; b && dumped < 6; b = b->next) {
                fprintf(stderr, "[TEST-UTID]   binding priv=%s:%d pub=%s:%d "
                        "proto=%s tomb=%d\n",
                        b->private_ip, b->private_port,
                        b->public_ip,  b->public_port,
                        b->protocol, b->deleted_ts_ms != 0);
                dumped++;
            }
        }
    }
    return 0;
}

/* ================================================================
 * IPDR JSON formatting and publishing
 * ================================================================ */

static void dr_cb(rd_kafka_t *rk, const rd_kafka_message_t *msg, void *opaque) {
    (void)rk; (void)opaque;
    if (msg->err) {
        g_stats.kafka_errors++;
        if (g_cfg.debug_logging)
            fprintf(stderr, "[KAFKA_ERR] %s\n", rd_kafka_message_errstr(msg));
    }
}

static int publish_ipdr(
    const char *utid, const char *srcip, uint16_t srcport,
    const char *dstip, uint16_t dstport, const char *protocol,
    int64_t createtime, int64_t endtime,
    uint64_t upbytes, uint64_t downbytes, uint32_t upcount, uint32_t downcount,
    const char *natip, int nat_port,
    int64_t nbr_start, int64_t nbr_end,
    const char *status, int restricted)
{
    char nat_ip_f[64], nat_port_f[24], nbr_start_f[32], nbr_end_f[32];

    if (natip && natip[0])
        snprintf(nat_ip_f, sizeof(nat_ip_f), "\"%s\"", natip);
    else
        strcpy(nat_ip_f, "null");

    if (nat_port > 0)
        snprintf(nat_port_f, sizeof(nat_port_f), "%d", nat_port);
    else
        strcpy(nat_port_f, "null");

    if (nbr_start > 0)
        snprintf(nbr_start_f, sizeof(nbr_start_f), "%" PRId64, nbr_start);
    else
        strcpy(nbr_start_f, "null");

    if (nbr_end > 0)
        snprintf(nbr_end_f, sizeof(nbr_end_f), "%" PRId64, nbr_end);
    else
        strcpy(nbr_end_f, "null");

    char json[2048];
    int n = snprintf(json, sizeof(json),
        "{\"srcip\":\"%s\","
        "\"dstip\":\"%s\","
        "\"srcport\":%u,"
        "\"dstport\":%u,"
        "\"protocol\":\"%s\","
        "\"createtime\":%" PRId64 ","
        "\"endtime\":%" PRId64 ","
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

    if (n < 0 || n >= (int)sizeof(json)) { g_stats.kafka_errors++; return -1; }

    int r = rd_kafka_produce(g_out_topic, RD_KAFKA_PARTITION_UA,
                             RD_KAFKA_MSG_F_COPY,
                             json, (size_t)n,
                             utid, 24, NULL);
    if (r != 0) {
        g_stats.kafka_errors++;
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

static void emit_ipdr(const buffered_flow_t *flow) {
    nbr_match_t m;
    int found = find_nbr(flow, &m);

    int64_t ct = adjust_ts(flow->start_ts_ms);
    int64_t et = adjust_ts(flow->end_ts_ms);

    if (found) {
        const nbr_binding_t *nc = m.binding;
        const char *protocol = nc->protocol[0] ? proto_str_norm(nc->protocol) : proto_str(flow->proto);

        const char *srcip; uint16_t srcport;
        const char *dstip; uint16_t dstport;

        if (strcmp(m.direction, "outbound") == 0) {
            srcip = nc->private_ip;  srcport = (uint16_t)nc->private_port;
            dstip = flow->dst_ip;    dstport = flow->dst_port;
        } else {
            srcip = flow->src_ip;    srcport = flow->src_port;
            dstip = nc->private_ip;
            dstport = flow->dst_port ? flow->dst_port : (uint16_t)nc->private_port;
        }

        int64_t ns = adjust_ts(nc->created_ts_ms);
        int64_t ne = nc->deleted_ts_ms ? adjust_ts(nc->deleted_ts_ms) : 0;

        publish_ipdr(flow->utid_hex,
                     srcip, srcport, dstip, dstport, protocol,
                     ct, et,
                     flow->bytes_fwd, flow->bytes_rev,
                     flow->pkts_fwd,  flow->pkts_rev,
                     nc->public_ip,   nc->public_port,
                     ns, ne, "MAPPED", nc->restricted);
        g_stats.ipdr_mapped++;
    } else if (flow->l3v == 6) {
        /* IPv6: no NAT. Use cached per-UTID restricted flag.
         * If UTID never warmed up (rare, edge case), use compliance fallback. */
        nbr_entry_t *e = nbr_find(flow->utid_hex);
        int restricted = (e && e->warm) ? e->restricted
                                        : g_cfg.ipv6_unknown_restricted;
        publish_ipdr(flow->utid_hex,
                     flow->src_ip, flow->src_port,
                     flow->dst_ip, flow->dst_port,
                     proto_str(flow->proto),
                     ct, et,
                     flow->bytes_fwd, flow->bytes_rev,
                     flow->pkts_fwd,  flow->pkts_rev,
                     flow->src_ip, flow->src_port,   /* natip = srcip */
                     0, 0, "MAPPED", restricted);
        g_stats.ipdr_mapped++;
    } else {
        g_stats.ipdr_unmapped++;
        g_stats.ipdr_dropped++;
        return;
    }
}

/* ================================================================
 * Message handlers
 * ================================================================ */

static void handle_flow(const void *payload, size_t len,
                        const void *key,     size_t key_len)
{
    g_stats.flows_rcv++;

    if (len < BINARY_FLOW_RECORD_MIN_SIZE) { g_stats.parse_errors++; return; }

    const binary_flow_record_v1_t *r = (const binary_flow_record_v1_t *)payload;
    if (r->version != BINARY_FLOW_RECORD_VERSION) { g_stats.parse_errors++; return; }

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
    f.start_ts_ms = (int64_t)(be64toh(r->first_ts_ns) / 1000000ULL);
    f.end_ts_ms   = (int64_t)(be64toh(r->last_ts_ns)  / 1000000ULL);
    f.bytes_fwd   = be64toh(r->bytes_fwd);
    f.bytes_rev   = be64toh(r->bytes_rev);
    f.pkts_fwd    = be32toh(r->pkts_fwd);
    f.pkts_rev    = be32toh(r->pkts_rev);

    g_stats.flows_ok++;

    if (utid_match_filter(f.utid_hex)) {
        fprintf(stderr, "[TEST-UTID] FLOW utid=%s l3v=%u proto=%s "
                "%s:%u -> %s:%u fwd=%" PRIu64 "B/%u rev=%" PRIu64 "B/%u "
                "first_ts_ms=%" PRId64 " last_ts_ms=%" PRId64 " (now_ms=%" PRId64 ")\n",
                f.utid_hex, f.l3v, proto_str(f.proto),
                f.src_ip, f.src_port, f.dst_ip, f.dst_port,
                f.bytes_fwd, f.pkts_fwd, f.bytes_rev, f.pkts_rev,
                f.start_ts_ms, f.end_ts_ms, wall_ms());
    }

    /* Log first 30 flows so user can verify parsing & UTID hex */
    if (g_stats.flows_ok <= 30) {
        fprintf(stderr, "[FLOW] #%" PRIu64 " utid=%s l3v=%u proto=%s "
                "%s:%u -> %s:%u fwd=%" PRIu64 "B/%u pkts rev=%" PRIu64 "B/%u pkts "
                "first_ts_ms=%" PRId64 "\n",
                g_stats.flows_ok, f.utid_hex, f.l3v, proto_str(f.proto),
                f.src_ip, f.src_port, f.dst_ip, f.dst_port,
                f.bytes_fwd, f.pkts_fwd, f.bytes_rev, f.pkts_rev,
                f.start_ts_ms);
    }

    /* IPv6: no NAT. If UTID is warm (any NBR seen), emit immediately using
     * cached restricted flag. Otherwise buffer briefly so we don't mislabel
     * the first flow per UTID at startup. */
    if (f.l3v == 6) {
        nbr_entry_t *ev6 = nbr_find(f.utid_hex);
        if (ev6 && ev6->warm) {
            emit_ipdr(&f);
            g_stats.ipv6_warm_emit++;
            return;
        }
        /* fall through to buffering below */
    } else {
        /* IPv4: try immediate NBR match */
        nbr_match_t m;
        if (find_nbr(&f, &m)) {
            emit_ipdr(&f);
            return;
        }
    }

    /* Buffer for delayed matching */
    if (g_fbuf_len >= FLOW_BUFFER_MAX) {
        /* Buffer full: output immediately as UNMAPPED/dropped */
        emit_ipdr(&f);
        return;
    }

    f.buffer_time_ms = mono_ms();
    f.active         = 1;
    buffered_flow_t *slot = fbuf_alloc();
    if (slot) {
        *slot = f;
        g_stats.flows_buffered++;
        if (f.l3v == 6) g_stats.ipv6_buffered++;
    } else {
        emit_ipdr(&f);
    }
}

/* ================================================================
 * Shared helper: store an NBR record and trigger buffered-flow retry
 * ================================================================ */

static void nbr_store_and_match(const char *utid_hex, const nbr_record_t *rec) {
    nbr_entry_t *e = nbr_get_or_create(utid_hex);
    if (!e) return;

    int is_created = (strcmp(rec->event_type, "NBR_CREATED") == 0);
    int is_deleted = (strcmp(rec->event_type, "NBR_DELETED") == 0);
    int applied = 0;
    int was_warm = e->warm;

    /* Per-UTID restricted flag: latest CREATED wins; ignore DELETEs (a
     * DELETE just removes one binding — terminal still exists). */
    if (is_created) {
        e->restricted = (uint8_t)rec->restricted;
    }
    e->warm = 1;

    if (is_created) {
        applied = (nbr_insert_created(e, rec) != NULL);
        g_stats.nbr_created++;
    } else if (is_deleted) {
        applied = nbr_mark_deleted(e, rec);
        g_stats.nbr_deleted++;
    }

    // if (g_cfg.print_nbr_utid) {
    //     fprintf(stderr, "[NBR-UTID] %s type=%s priv=%s:%d pub=%s:%d "
    //             "proto=%s ts=%" PRId64 " applied=%d\n",
    //             utid_hex, rec->event_type,
    //             rec->private_ip, rec->private_port,
    //             rec->public_ip,  rec->public_port,
    //             rec->protocol, rec->timestamp_ms, applied);
    // }

    if (utid_match_filter(utid_hex)) {
        fprintf(stderr, "[TEST-UTID] NBR utid=%s type=%s priv=%s/%d:%d "
                "pub=%s/%d:%d proto=%s restr=%d ts_ms=%" PRId64
                " applied=%d total_bindings=%d tombstones=%d "
                "(now_ms=%" PRId64 " age_s=%" PRId64 ")\n",
                utid_hex, rec->event_type,
                rec->private_ip, rec->private_prefix, rec->private_port,
                rec->public_ip,  rec->public_prefix,  rec->public_port,
                rec->protocol, rec->restricted, rec->timestamp_ms,
                applied, e->count, e->tombstones,
                wall_ms(), (wall_ms() - rec->timestamp_ms) / 1000);
    }

    /* On a new CREATED, retry buffered flows for this UTID.
     * IPv6 flows: flush unconditionally on first warm (no NBR match needed).
     * IPv4 flows: retry NBR match. */
    int first_warm = (!was_warm && e->warm);
    if ((is_created && applied) || first_warm) {
        for (int i = 0; i < g_fbuf_len; i++) {
            buffered_flow_t *bf = &g_fbuf[i];
            if (!bf->active) continue;
            if (strcmp(bf->utid_hex, utid_hex) != 0) continue;
            if (bf->l3v == 6) {
                if (first_warm) {
                    emit_ipdr(bf);
                    bf->active = 0;
                    g_stats.ipv6_warm_flushed++;
                }
            } else {
                nbr_match_t nm;
                if (find_nbr(bf, &nm)) { emit_ipdr(bf); bf->active = 0; }
            }
        }
    }
}

/* ================================================================
 * NBR handler: JSON format (nbr-topic)
 * ================================================================ */

static void handle_nbr_json(const char *json, size_t len, const char *utid_hex) {
    nbr_record_t rec;
    memset(&rec, 0, sizeof(rec));

    if (!jstr(json, "event_type", rec.event_type, sizeof(rec.event_type))) {
        g_stats.nbr_parse_fail++;
        if (g_stats.nbr_parse_fail <= 3)
            fprintf(stderr, "[NBR-WARN] JSON missing 'event_type'. First 80 chars: %.80s\n", json);
        return;
    }

    char cidr[64];
    if (jstr(json, "source_ip_cidr", cidr, sizeof(cidr))) {
        char *sl = strchr(cidr, '/');
        if (sl) { *sl = '\0'; rec.private_prefix = atoi(sl + 1); }
        else    { rec.private_prefix = is_ipv4(cidr) ? 32 : 128; }
        strncpy(rec.private_ip, cidr, sizeof(rec.private_ip) - 1);
    }
    if (jstr(json, "nat_ip_cidr", cidr, sizeof(cidr))) {
        char *sl = strchr(cidr, '/');
        if (sl) { *sl = '\0'; rec.public_prefix = atoi(sl + 1); }
        else    { rec.public_prefix = is_ipv4(cidr) ? 32 : 128; }
        strncpy(rec.public_ip, cidr, sizeof(rec.public_ip) - 1);
    }

    long long tmp;
    if (jll(json, "source_port", &tmp)) rec.private_port = (int)tmp;
    if (jll(json, "nat_port",    &tmp)) rec.public_port  = (int)tmp;
    if (jll(json, "nanoseconds", &tmp)) rec.timestamp_ms = tmp / 1000000LL;

    jstr(json, "protocol", rec.protocol, sizeof(rec.protocol));
    for (char *p = rec.protocol; *p; p++) *p = (char)toupper((unsigned char)*p);
    jbool(json, "restricted", &rec.restricted);

    nbr_store_and_match(utid_hex, &rec);
    (void)len;
}

/* ================================================================
 * NBR handler: Protobuf binary format via protobuf-c (nbr-topic-binary)
 *
 * Uses nbr_exporter.pb-c.h/.c generated from nbr_exporter.proto.
 * The ExportNatBindingRecordRequest message contains parallel repeated
 * arrays; each index i corresponds to one NBR record.
 *
 * UTID reconstruction:
 *   utid_hi = fixed32 value → big-endian bytes → high 4 bytes of UTID
 *   utid_lo = fixed64 value → big-endian bytes → low 8 bytes of UTID
 * ================================================================ */

static const char *nbr_proto_to_str(SpaceX__API__ThirdParty__PIIExport__NbrProtocol p) {
    switch (p) {
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_PROTOCOL__NBR_TCP:    return "TCP";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_PROTOCOL__NBR_UDP:    return "UDP";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_PROTOCOL__NBR_HOPOPT: return "HOPOPT";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_PROTOCOL__NBR_ICMP:   return "ICMP";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_PROTOCOL__NBR_IGMP:   return "IGMP";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_PROTOCOL__NBR_GGP:    return "GGP";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_PROTOCOL__NBR_ST:     return "ST";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_PROTOCOL__NBR_CBT:    return "CBT";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_PROTOCOL__NBR_EGP:    return "EGP";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_PROTOCOL__NBR_IGP:    return "IGP";
        default:                                                              return "UNKNOWN";
    }
}

static const char *nbr_event_to_str(SpaceX__API__ThirdParty__PIIExport__NbrEventType ev) {
    switch (ev) {
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_EVENT_TYPE__NBR_CREATED: return "NBR_CREATED";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_EVENT_TYPE__NBR_DELETED: return "NBR_DELETED";
        case SPACE_X__API__THIRD_PARTY__PIIEXPORT__NBR_EVENT_TYPE__NBR_RESENT:  return "NBR_CREATED";
        default:                                                                 return "NBR_EVENTTYPE_UNKNOWN";
    }
}

static void handle_nbr_proto(const void *payload, size_t len) {
    SpaceX__API__ThirdParty__PIIExport__ExportNatBindingRecordRequest *msg =
        space_x__api__third_party__piiexport__export_nat_binding_record_request__unpack(
            NULL, len, (const uint8_t *)payload);

    if (!msg) {
        g_stats.nbr_parse_fail++;
        if (g_stats.nbr_parse_fail <= 3)
            fprintf(stderr, "[NBR-WARN] protobuf-c unpack failed (len=%zu)\n", len);
        return;
    }

    size_t n = msg->n_nanoseconds;
    if (n == 0) {
        space_x__api__third_party__piiexport__export_nat_binding_record_request__free_unpacked(msg, NULL);
        return;
    }

    for (size_t i = 0; i < n; i++) {
        /* Reconstruct 12-byte UTID as big-endian bytes. */
        uint8_t utid12[12];
        uint32_t hi_be = htobe32(i < msg->n_utid_hi ? msg->utid_hi[i] : 0);
        uint64_t lo_be = htobe64(i < msg->n_utid_lo ? msg->utid_lo[i] : 0);
        memcpy(utid12,     &hi_be, 4);
        memcpy(utid12 + 4, &lo_be, 8);

        char utid_hex[25];
        utid_to_hex(utid12, utid_hex);

        nbr_record_t rec;
        memset(&rec, 0, sizeof(rec));

        strncpy(rec.event_type,
                nbr_event_to_str(i < msg->n_event_type ? msg->event_type[i] : 0),
                sizeof(rec.event_type) - 1);

        if (i < msg->n_source_ip_cidr && msg->source_ip_cidr[i]) {
            char *src = msg->source_ip_cidr[i];
            char *sl = strchr(src, '/');
            if (sl) {
                char tmp[64];
                size_t ip_len = (size_t)(sl - src);
                if (ip_len >= sizeof(tmp)) ip_len = sizeof(tmp) - 1;
                memcpy(tmp, src, ip_len); tmp[ip_len] = '\0';
                rec.private_prefix = atoi(sl + 1);
                strncpy(rec.private_ip, tmp, sizeof(rec.private_ip) - 1);
            } else {
                rec.private_prefix = is_ipv4(src) ? 32 : 128;
                strncpy(rec.private_ip, src, sizeof(rec.private_ip) - 1);
            }
        }
        rec.private_port = (i < msg->n_source_port) ? (int)msg->source_port[i] : 0;

        if (i < msg->n_nat_ip_cidr && msg->nat_ip_cidr[i]) {
            char *nat = msg->nat_ip_cidr[i];
            char *sl = strchr(nat, '/');
            if (sl) {
                char tmp[64];
                size_t ip_len = (size_t)(sl - nat);
                if (ip_len >= sizeof(tmp)) ip_len = sizeof(tmp) - 1;
                memcpy(tmp, nat, ip_len); tmp[ip_len] = '\0';
                rec.public_prefix = atoi(sl + 1);
                strncpy(rec.public_ip, tmp, sizeof(rec.public_ip) - 1);
            } else {
                rec.public_prefix = is_ipv4(nat) ? 32 : 128;
                strncpy(rec.public_ip, nat, sizeof(rec.public_ip) - 1);
            }
        }
        rec.public_port = (i < msg->n_nat_port) ? (int)msg->nat_port[i] : 0;

        strncpy(rec.protocol,
                nbr_proto_to_str(i < msg->n_protocol ? msg->protocol[i] : 0),
                sizeof(rec.protocol) - 1);

        rec.timestamp_ms = (i < msg->n_nanoseconds) ?
            (int64_t)(msg->nanoseconds[i] / 1000000ULL) : 0;
        rec.restricted = (i < msg->n_restricted) ? (msg->restricted[i] ? 1 : 0) : 0;

        nbr_store_and_match(utid_hex, &rec);
    }

    space_x__api__third_party__piiexport__export_nat_binding_record_request__free_unpacked(msg, NULL);
}

/* ================================================================
 * NBR dispatcher: auto-detects JSON vs protobuf by first byte
 * JSON starts with '{' (0x7B); protobuf starts with a varint tag byte
 * ================================================================ */

/* Parse the test_utid_filter as 12 raw bytes (BE) and a reversed copy (LE).
 * Used by handle_nbr() to scan raw NBR Kafka payloads for the test UTID
 * regardless of how protobuf decoding splits/encodes it. */
static int parse_test_utid_bytes(uint8_t be[12], uint8_t le[12]) {
    if (strlen(g_cfg.test_utid_filter) < 24) return 0;
    for (int i = 0; i < 12; i++) {
        unsigned int b;
        if (sscanf(g_cfg.test_utid_filter + i * 2, "%2x", &b) != 1) return 0;
        be[i]      = (uint8_t)b;
        le[11 - i] = (uint8_t)b;
    }
    return 1;
}

static int memmem_simple(const uint8_t *hay, size_t hay_len,
                         const uint8_t *needle, size_t n_len) {
    if (n_len == 0 || hay_len < n_len) return -1;
    for (size_t i = 0; i + n_len <= hay_len; i++)
        if (memcmp(hay + i, needle, n_len) == 0) return (int)i;
    return -1;
}

static void scan_raw_for_test_utid(const void *payload, size_t len,
                                   const void *key, size_t key_len)
{
    uint8_t be[12], le[12];
    if (!parse_test_utid_bytes(be, le)) return;

    int p_be = memmem_simple(payload, len, be, 12);
    int p_le = memmem_simple(payload, len, le, 12);
    int k_be = key ? memmem_simple(key, key_len, be, 12) : -1;
    int k_le = key ? memmem_simple(key, key_len, le, 12) : -1;

    if (p_be < 0 && p_le < 0 && k_be < 0 && k_le < 0) return;

    fprintf(stderr,
        "[TEST-UTID] RAW HIT in NBR msg #%" PRIu64
        " (key BE=%d LE=%d ; payload BE=%d LE=%d)  payload_len=%zu\n",
        g_stats.nbr_rcv, k_be, k_le, p_be, p_le, len);
    if (key && key_len > 0)
        hexdump("[TEST-UTID]   key    ", key, key_len, key_len);
    /* dump up to 512 bytes of the payload so we can see context. */
    hexdump("[TEST-UTID]   payload", payload, len, 512);
}

static void handle_nbr(const void *payload, size_t len,
                       const void *key,     size_t key_len)
{
    g_stats.nbr_rcv++;
    scan_raw_for_test_utid(payload, len, key, key_len);

    if (!payload || len == 0) return;

    const uint8_t first = *(const uint8_t *)payload;

    int force_json = (g_cfg.nbr_type[0] && strcmp(g_cfg.nbr_type, "json") == 0);
    int force_proto = (g_cfg.nbr_type[0] && strcmp(g_cfg.nbr_type, "proto") == 0);

    if (force_json) {
        /* Forced JSON mode — UTID from Kafka key or JSON body */
        char utid_hex[25];
        char *json = strndup((const char *)payload, len);
        if (!json) return;

        if (key && key_len == 12) {
            utid_to_hex((const uint8_t *)key, utid_hex);
        } else {
            /* Try extracting utid from JSON body */
            char utid_b64[64];
            if (jstr(json, "utid", utid_b64, sizeof(utid_b64))) {
                /* utid in JSON is base64-encoded 12 bytes → decode to hex */
                uint8_t raw[12];
                int dec_len = base64_decode(utid_b64, raw, sizeof(raw));
                if (dec_len == 12) {
                    utid_to_hex(raw, utid_hex);
                } else {
                    /* Treat as raw hex string */
                    strncpy(utid_hex, utid_b64, 24);
                    utid_hex[24] = '\0';
                }
            } else {
                g_stats.nbr_bad_key++;
                if (g_stats.nbr_bad_key <= 3)
                    fprintf(stderr, "[NBR-WARN] no Kafka key (len=%zu) and no 'utid' in JSON\n", key_len);
                free(json);
                return;
            }
        }
        handle_nbr_json(json, len, utid_hex);
        free(json);
    } else if (force_proto) {
        /* Forced protobuf mode — UTID embedded in payload */
        handle_nbr_proto(payload, len);
    } else if (first == '{') {
        /* Auto-detect: JSON format — UTID from Kafka key or JSON body */
        char utid_hex[25];
        char *json = strndup((const char *)payload, len);
        if (!json) return;

        if (key && key_len == 12) {
            utid_to_hex((const uint8_t *)key, utid_hex);
        } else {
            char utid_val[64];
            if (jstr(json, "utid", utid_val, sizeof(utid_val))) {
                uint8_t raw[12];
                int dec_len = base64_decode(utid_val, raw, sizeof(raw));
                if (dec_len == 12) {
                    utid_to_hex(raw, utid_hex);
                } else {
                    strncpy(utid_hex, utid_val, 24);
                    utid_hex[24] = '\0';
                }
            } else {
                g_stats.nbr_bad_key++;
                if (g_stats.nbr_bad_key <= 3)
                    fprintf(stderr, "[NBR-WARN] no Kafka key (len=%zu) and no 'utid' in JSON\n", key_len);
                free(json);
                return;
            }
        }
        handle_nbr_json(json, len, utid_hex);
        free(json);
    } else {
        /* Auto-detect: Protobuf binary format */
        handle_nbr_proto(payload, len);
    }
}

/* ================================================================
 * Periodic tasks
 * ================================================================ */

static void expire_buffered_flows(void) {
    int64_t now    = mono_ms();
    int64_t cutoff_v4 = now - g_cfg.flow_buffer_timeout_ms;
    int64_t cutoff_v6 = now - g_cfg.ipv6_warmup_timeout_ms;
    int expired = 0;

    static int diag_logged = 0;          /* cap diagnostic spam */
    const int DIAG_MAX = 20;             /* per call */

    for (int i = 0; i < g_fbuf_len; i++) {
        buffered_flow_t *bf = &g_fbuf[i];
        if (!bf->active) continue;
        int64_t cutoff = (bf->l3v == 6) ? cutoff_v6 : cutoff_v4;
        if (bf->buffer_time_ms > cutoff) continue;

        /* IPv6: no NBR match needed. Emit with fallback restricted value. */
        if (bf->l3v == 6) {
            emit_ipdr(bf);
            g_stats.ipv6_warm_expired++;
            g_stats.flows_expired++;
            bf->active = 0;
            expired++;
            continue;
        }

        /* IPv4: one last matching attempt before expiry */
        nbr_match_t nm;
        int matched = find_nbr(bf, &nm);

        if (!matched && diag_logged < DIAG_MAX) {
            nbr_entry_t *e = nbr_find(bf->utid_hex);
            int total = e ? e->count : 0;
            int active_b = e ? (e->count - e->tombstones) : 0;
            int tombs = e ? e->tombstones : 0;

            fprintf(stderr, "[EXPIRE-DIAG] utid=%s flow=%s:%u -> %s:%u proto=%s "
                    "nbr_entry=%s bindings=%d active=%d tombstones=%d age_ms=%" PRId64 "\n",
                    bf->utid_hex, bf->src_ip, bf->src_port,
                    bf->dst_ip, bf->dst_port, proto_str(bf->proto),
                    e ? "yes" : "NO",
                    total, active_b, tombs,
                    now - bf->buffer_time_ms);

            /* Dump up to 5 candidate bindings so we can see if private_ip ever matches */
            if (e) {
                int dumped = 0;
                for (int b_i = 0; b_i < UTID_PRIV_BUCKETS && dumped < 5; b_i++) {
                    for (nbr_binding_t *b = e->priv_buckets[b_i]; b && dumped < 5; b = b->next) {
                        fprintf(stderr, "[EXPIRE-DIAG]   binding priv=%s/%d:%d pub=%s:%d "
                                "proto=%s tomb=%d\n",
                                b->private_ip, b->private_prefix, b->private_port,
                                b->public_ip, b->public_port,
                                b->protocol, b->deleted_ts_ms != 0);
                        dumped++;
                    }
                }
            }
            diag_logged++;
        }

        if (!matched && g_cfg.drop_unmapped) {
            g_stats.ipdr_dropped++;
        } else {
            emit_ipdr(bf);
        }
        g_stats.flows_expired++;
        bf->active = 0;
        expired++;
    }
    if (expired > 0) diag_logged = 0;    /* reset for next sweep */
    if (expired > 0) {
        fbuf_compact();
        if (g_cfg.debug_logging)
            fprintf(stderr, "[IPDR] Expired %d buffered flows\n", expired);
    }
}

static void dump_nbr_utids(void) {
    fprintf(stderr, "[STATS] NBR table contents (%d UTIDs):\n", g_nbr_utid_count);
    int shown = 0;
    for (int i = 0; i < NBR_TABLE_BUCKETS && shown < 100; i++) {
        for (nbr_entry_t *e = g_nbr_table[i]; e && shown < 100; e = e->next) {
            int active_b = e->count - e->tombstones;
            fprintf(stderr, "[STATS]   utid=%s bindings=%d active=%d tombstones=%d\n",
                    e->utid_hex, e->count, active_b, e->tombstones);
            shown++;
        }
    }
    if (g_nbr_utid_count > shown)
        fprintf(stderr, "[STATS]   ... and %d more\n", g_nbr_utid_count - shown);
}

static void print_stats(void) {
    int active = 0;
    for (int i = 0; i < g_fbuf_len; i++) if (g_fbuf[i].active) active++;

    uint64_t total_ipdr = g_stats.ipdr_mapped + g_stats.ipdr_unmapped + g_stats.ipdr_dropped;
    double map_pct  = total_ipdr > 0 ? (100.0 * g_stats.ipdr_mapped  / total_ipdr) : 0.0;
    double umap_pct = total_ipdr > 0 ? (100.0 * g_stats.ipdr_unmapped / total_ipdr) : 0.0;
    double drop_pct = total_ipdr > 0 ? (100.0 * g_stats.ipdr_dropped  / total_ipdr) : 0.0;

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
        "  bad_key=%" PRIu64 "  parse_fail=%" PRIu64
        "  cap_overflow=%" PRIu64 "\n"
        "  IPDR    total=%" PRIu64
        "  mapped=%" PRIu64 "(%.1f%%)"
        "  unmapped=%" PRIu64 "(%.1f%%)"
        "  dropped=%" PRIu64 "(%.1f%%)\n"
        "  IPv6    warm_emit=%" PRIu64 "  buffered=%" PRIu64
        "  warm_flushed=%" PRIu64 "  warm_expired=%" PRIu64 "\n"
        "  KAFKA   produced=%" PRIu64 "  errors=%" PRIu64 "\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n",
        timebuf,
        g_stats.flows_rcv, g_stats.flows_ok,
        active, g_stats.flows_expired, g_stats.parse_errors,
        g_stats.nbr_rcv, g_stats.nbr_created, g_stats.nbr_deleted,
        g_nbr_utid_count, g_stats.nbr_bad_key, g_stats.nbr_parse_fail,
        g_nbr_evicted_overflow,
        total_ipdr,
        g_stats.ipdr_mapped,   map_pct,
        g_stats.ipdr_unmapped, umap_pct,
        g_stats.ipdr_dropped,  drop_pct,
        g_stats.ipv6_warm_emit, g_stats.ipv6_buffered,
        g_stats.ipv6_warm_flushed, g_stats.ipv6_warm_expired,
        g_stats.ipdr_produced, g_stats.kafka_errors);

    dump_nbr_utids();

    /* CSV stats file */
    if (g_stats_fp) {
        fprintf(g_stats_fp,
            "%s,%" PRIu64 ",%" PRIu64 ",%d,%" PRIu64 ",%" PRIu64
            ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%d"
            ",%" PRIu64 ",%" PRIu64 ",%" PRIu64 ",%" PRIu64
            ",%.2f,%.2f,%.2f"
            ",%" PRIu64 ",%" PRIu64 "\n",
            timebuf,
            g_stats.flows_rcv, g_stats.flows_ok,
            active, g_stats.flows_expired, g_stats.parse_errors,
            g_stats.nbr_rcv, g_stats.nbr_created, g_stats.nbr_deleted,
            g_nbr_utid_count,
            total_ipdr, g_stats.ipdr_mapped, g_stats.ipdr_unmapped, g_stats.ipdr_dropped,
            map_pct, umap_pct, drop_pct,
            g_stats.ipdr_produced, g_stats.kafka_errors);
        fflush(g_stats_fp);
    }
}

/* ================================================================
 * Kafka setup
 * ================================================================ */

static void startup_rebalance_cb(rd_kafka_t *rk, rd_kafka_resp_err_t err,
                                 rd_kafka_topic_partition_list_t *partitions,
                                 void *opaque)
{
    (void)opaque;
    if (err == RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS) {
        if (g_startup_assignment)
            rd_kafka_topic_partition_list_destroy(g_startup_assignment);
        g_startup_assignment = rd_kafka_topic_partition_list_copy(partitions);
        rd_kafka_assign(rk, partitions);
        g_assignment_received = 1;
    } else if (err == RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS) {
        rd_kafka_assign(rk, NULL);
    } else {
        rd_kafka_assign(rk, NULL);
    }
}

static int setup_consumer(void) {
    char errstr[512];
    rd_kafka_conf_t *conf = rd_kafka_conf_new();

    rd_kafka_conf_set(conf, "bootstrap.servers",    g_cfg.brokers,     errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "group.id",             g_cfg.group_id,    errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "auto.offset.reset",    g_cfg.auto_offset_reset, errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "enable.auto.commit",   "true",            errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "fetch.min.bytes",      "131072",          errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "fetch.wait.max.ms",    "250",             errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "session.timeout.ms",   "30000",           errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "heartbeat.interval.ms","3000",            errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "max.partition.fetch.bytes", "8388608",    errstr, sizeof(errstr));

    g_consumer = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr));
    if (!g_consumer) {
        fprintf(stderr, "[IPDR] Failed to create consumer: %s\n", errstr);
        return -1;
    }
    rd_kafka_poll_set_consumer(g_consumer);

    rd_kafka_topic_partition_list_t *topics = rd_kafka_topic_partition_list_new(2);
    rd_kafka_topic_partition_list_add(topics, g_cfg.flow_topic, RD_KAFKA_PARTITION_UA);
    rd_kafka_topic_partition_list_add(topics, g_cfg.nbr_topic,  RD_KAFKA_PARTITION_UA);

    rd_kafka_resp_err_t err = rd_kafka_subscribe(g_consumer, topics);
    rd_kafka_topic_partition_list_destroy(topics);
    if (err) {
        fprintf(stderr, "[IPDR] Subscribe failed: %s\n", rd_kafka_err2str(err));
        return -1;
    }
    return 0;
}

static int setup_producer(void) {
    char errstr[512];
    rd_kafka_conf_t *conf = rd_kafka_conf_new();
    rd_kafka_conf_set_dr_msg_cb(conf, dr_cb);

    rd_kafka_conf_set(conf, "bootstrap.servers",              g_cfg.brokers, errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "acks",                           "1",           errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "linger.ms",                      "10",          errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "compression.type",               "lz4",         errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "batch.size",                     "65536",       errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "queue.buffering.max.messages",   "200000",      errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "queue.buffering.max.kbytes",     "131072",      errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "retries",                        "3",           errstr, sizeof(errstr));
    rd_kafka_conf_set(conf, "retry.backoff.ms",               "100",         errstr, sizeof(errstr));

    g_producer = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
    if (!g_producer) {
        fprintf(stderr, "[IPDR] Failed to create producer: %s\n", errstr);
        return -1;
    }
    g_out_topic = rd_kafka_topic_new(g_producer, g_cfg.ipdr_topic, NULL);
    if (!g_out_topic) {
        fprintf(stderr, "[IPDR] Failed to create topic handle for %s\n", g_cfg.ipdr_topic);
        return -1;
    }
    return 0;
}

/* ================================================================
 * Config loading (env vars + CLI)
 * ================================================================ */

static void usage(const char *prog) {
    printf(
        "Usage: %s [options]\n\n"
        "Options:\n"
        "  --config <path>         INI config file (applied after defaults, before env/CLI)\n"
        "  --brokers <host:port>   Kafka brokers            (default: localhost:9092)\n"
        "  --flow-topic <topic>    Binary flow input topic   (default: flows-binary)\n"
        "  --nbr-topic  <topic>    NBR JSON input topic      (default: nbr-topic)\n"
        "  --ipdr-topic <topic>    IPDR JSON output topic    (default: ipdr-export-binary)\n"
        "  --group-id   <id>       Consumer group ID         (default: ipdr-generator)\n"
        "  --stats-interval <sec>  Stats print interval in seconds  (default: 10)\n"
        "  --drop-unmapped         Drop IPDR records without NBR match\n"
        "  --convert-ist           Subtract 5.5h from flow timestamps (IST->UTC)\n"
        "  --debug                 Enable verbose debug logging\n"
        "  --stats-file <path>     Append stats rows to CSV file\n"
        "  --print-nbr-utid        Print UTID for every NBR record received\n"
        "  --nbr-type <type>       NBR message format: proto, json (default: auto-detect)\n"
        "  --ipv6-warmup-ms <ms>   IPv6 per-UTID warmup timeout    (default: 30000)\n"
        "  --ipv6-unknown-restricted <0|1>  IPv6 fallback flag if UTID never warms (default: 1)\n"
        "  --version, -V           Print version and exit\n"
        "  --help                  Show this help\n\n"
        "Precedence: defaults < --config INI < env vars < CLI flags\n\n"
        "Environment variables (lower priority than flags):\n"
        "  KAFKA_BROKER / KAFKA_BROKERS\n"
        "  FLOW_TOPIC, NBR_TOPIC, IPDR_TOPIC, KAFKA_GROUP_ID\n"
        "  FLOW_BUFFER_TIMEOUT_MS    (default: 60000)\n"
        "  STATS_INTERVAL_SEC        (default: 300)\n"
        "  FLOW_EXPORT_CONVERT_IST_TO_UTC  (0/1)\n"
        "  DROP_UNMAPPED_IPDRS             (0/1)\n"
        "  IPDR_DEBUG_LOGGING              (0/1)\n"
      "  PRINT_NBR_UTID                  (0/1)\n"
         "  NBR_TYPE                        (proto, json)\n"
         "  TEST_UTID_FILTER                (hex prefix for detailed logging)\n",
        prog);
}

/* ----------------------------------------------------------------
 * Minimal INI parser. Sections are accepted but ignored — keys are
 * matched flat. Supports `key = value`, '#' and ';' comments, and
 * surrounding whitespace. Unknown keys are warned but not fatal.
 * ---------------------------------------------------------------- */

static char *ini_strip(char *s) {
    while (*s && isspace((unsigned char)*s)) s++;
    char *end = s + strlen(s);
    while (end > s && isspace((unsigned char)end[-1])) *--end = '\0';
    return s;
}

static int ini_truthy(const char *v) {
    return (!strcasecmp(v,"1") || !strcasecmp(v,"true") ||
            !strcasecmp(v,"yes") || !strcasecmp(v,"on"));
}

static int load_ini(const char *path) {
    FILE *fp = fopen(path, "r");
    if (!fp) {
        fprintf(stderr, "[IPDR] ERROR: cannot open config file %s: %s\n",
                path, strerror(errno));
        return -1;
    }

    char line[512];
    int lineno = 0;
    while (fgets(line, sizeof(line), fp)) {
        lineno++;
        char *p = ini_strip(line);
        if (!*p || *p == '#' || *p == ';' || *p == '[') continue;

        char *eq = strchr(p, '=');
        if (!eq) {
            fprintf(stderr, "[IPDR] WARN: %s:%d: no '=' in line, skipping\n", path, lineno);
            continue;
        }
        *eq = '\0';
        char *key = ini_strip(p);
        char *val = ini_strip(eq + 1);

        /* strip optional surrounding quotes on value */
        size_t vlen = strlen(val);
        if (vlen >= 2 && ((val[0] == '"' && val[vlen-1] == '"') ||
                          (val[0] == '\'' && val[vlen-1] == '\''))) {
            val[vlen-1] = '\0';
            val++;
        }

        if      (!strcasecmp(key, "brokers"))                  strncpy(g_cfg.brokers,    val, sizeof(g_cfg.brokers)   -1);
        else if (!strcasecmp(key, "flow_topic"))               strncpy(g_cfg.flow_topic, val, sizeof(g_cfg.flow_topic)-1);
        else if (!strcasecmp(key, "nbr_topic"))                strncpy(g_cfg.nbr_topic,  val, sizeof(g_cfg.nbr_topic) -1);
        else if (!strcasecmp(key, "ipdr_topic"))               strncpy(g_cfg.ipdr_topic, val, sizeof(g_cfg.ipdr_topic)-1);
        else if (!strcasecmp(key, "group_id"))                 strncpy(g_cfg.group_id,   val, sizeof(g_cfg.group_id)  -1);
        else if (!strcasecmp(key, "nbr_type"))                 strncpy(g_cfg.nbr_type,   val, sizeof(g_cfg.nbr_type)  -1);
        else if (!strcasecmp(key, "auto_offset_reset"))        strncpy(g_cfg.auto_offset_reset, val, sizeof(g_cfg.auto_offset_reset)-1);
        else if (!strcasecmp(key, "test_utid_filter"))         strncpy(g_cfg.test_utid_filter, val, sizeof(g_cfg.test_utid_filter)-1);
        else if (!strcasecmp(key, "stats_file"))               strncpy(g_cfg.stats_file, val, sizeof(g_cfg.stats_file)-1);
        else if (!strcasecmp(key, "stats_interval_sec"))       g_cfg.stats_interval_sec      = atol(val);
        else if (!strcasecmp(key, "flow_buffer_timeout_ms"))   g_cfg.flow_buffer_timeout_ms  = atol(val);
        else if (!strcasecmp(key, "cleanup_interval_sec"))     g_cfg.cleanup_interval_sec    = atol(val);
        else if (!strcasecmp(key, "ipv6_warmup_timeout_ms"))   g_cfg.ipv6_warmup_timeout_ms  = atol(val);
        else if (!strcasecmp(key, "ipv6_unknown_restricted"))  g_cfg.ipv6_unknown_restricted = ini_truthy(val);
        else if (!strcasecmp(key, "convert_ist"))              g_cfg.convert_ist_to_utc      = ini_truthy(val);
        else if (!strcasecmp(key, "drop_unmapped"))            g_cfg.drop_unmapped           = ini_truthy(val);
        else if (!strcasecmp(key, "debug"))                    g_cfg.debug_logging           = ini_truthy(val);
        else if (!strcasecmp(key, "print_nbr_utid"))           g_cfg.print_nbr_utid          = ini_truthy(val);
        else fprintf(stderr, "[IPDR] WARN: %s:%d: unknown key '%s'\n", path, lineno, key);
    }

    fclose(fp);
    fprintf(stderr, "[IPDR] loaded config: %s\n", path);
    return 0;
}

static void load_config(int argc, char *argv[]) {
    /* Defaults */
    strncpy(g_cfg.brokers,    "localhost:9092",       sizeof(g_cfg.brokers)   - 1);
    strncpy(g_cfg.flow_topic, "flows-binary",         sizeof(g_cfg.flow_topic)- 1);
    strncpy(g_cfg.nbr_topic,  "nbr-topic",            sizeof(g_cfg.nbr_topic) - 1);
    strncpy(g_cfg.ipdr_topic, "ipdr-export-binary",   sizeof(g_cfg.ipdr_topic)- 1);
    strncpy(g_cfg.group_id,   "ipdr-generator",        sizeof(g_cfg.group_id)  - 1);
    strncpy(g_cfg.auto_offset_reset, "latest",         sizeof(g_cfg.auto_offset_reset) - 1);
    g_cfg.flow_buffer_timeout_ms  = 300000;
    g_cfg.stats_interval_sec      = 10;
    g_cfg.cleanup_interval_sec    = 600;
    g_cfg.ipv6_warmup_timeout_ms  = 30000;  /* 30s wait for first NBR per UTID */
    g_cfg.ipv6_unknown_restricted = 1;      /* compliance-safe default */

    /* INI file: prescan CLI for --config; otherwise fall back to
     * configs/prod.conf next to the binary's app dir (cwd-relative).
     * Order: defaults < INI < env < CLI flags. */
    const char *ini_path = NULL;
    for (int i = 1; i < argc - 1; i++) {
        if (!strcmp(argv[i], "--config")) { ini_path = argv[i+1]; break; }
    }
    if (ini_path) {
        if (load_ini(ini_path) != 0) exit(1);
    } else {
        const char *candidates[] = {
            "configs/prod.conf",
            "../configs/prod.conf",
        };
        for (size_t i = 0; i < sizeof(candidates)/sizeof(candidates[0]); i++) {
            if (access(candidates[i], R_OK) == 0) {
                load_ini(candidates[i]);
                break;
            }
        }
    }

    /* Environment overrides */
    const char *e;
#define ESTR(env, dst)  if ((e = getenv(env))) strncpy(dst, e, sizeof(dst) - 1)
#define ELONG(env, dst) if ((e = getenv(env))) dst = atol(e)
#define EBOOL(env, dst) if ((e = getenv(env))) dst = (strcmp(e,"1")==0||strcmp(e,"true")==0||strcmp(e,"yes")==0)

    ESTR("KAFKA_BROKER",  g_cfg.brokers);
    ESTR("KAFKA_BROKERS", g_cfg.brokers);
    ESTR("FLOW_TOPIC",    g_cfg.flow_topic);
    ESTR("NBR_TOPIC",     g_cfg.nbr_topic);
    ESTR("IPDR_TOPIC",    g_cfg.ipdr_topic);
    ESTR("KAFKA_GROUP_ID",g_cfg.group_id);
    ESTR("TEST_UTID_FILTER", g_cfg.test_utid_filter);
    ELONG("FLOW_BUFFER_TIMEOUT_MS", g_cfg.flow_buffer_timeout_ms);
    ELONG("STATS_INTERVAL_SEC",     g_cfg.stats_interval_sec);
    ELONG("IPV6_WARMUP_TIMEOUT_MS", g_cfg.ipv6_warmup_timeout_ms);
    EBOOL("IPV6_UNKNOWN_RESTRICTED", g_cfg.ipv6_unknown_restricted);
    EBOOL("FLOW_EXPORT_CONVERT_IST_TO_UTC", g_cfg.convert_ist_to_utc);
    EBOOL("DROP_UNMAPPED_IPDRS",            g_cfg.drop_unmapped);
    EBOOL("IPDR_DEBUG_LOGGING",             g_cfg.debug_logging);
    EBOOL("PRINT_NBR_UTID",                 g_cfg.print_nbr_utid);
    ESTR("NBR_TYPE",                        g_cfg.nbr_type);

    /* CLI flags (highest priority) */
    for (int i = 1; i < argc; i++) {
        if      (!strcmp(argv[i],"--config")     && i+1<argc) { i++; /* already handled */ }
        else if (!strcmp(argv[i],"--brokers")    && i+1<argc) strncpy(g_cfg.brokers,    argv[++i], sizeof(g_cfg.brokers)   -1);
        else if (!strcmp(argv[i],"--flow-topic") && i+1<argc) strncpy(g_cfg.flow_topic, argv[++i], sizeof(g_cfg.flow_topic)-1);
        else if (!strcmp(argv[i],"--nbr-topic")  && i+1<argc) strncpy(g_cfg.nbr_topic,  argv[++i], sizeof(g_cfg.nbr_topic) -1);
        else if (!strcmp(argv[i],"--ipdr-topic") && i+1<argc) strncpy(g_cfg.ipdr_topic, argv[++i], sizeof(g_cfg.ipdr_topic)-1);
        else if (!strcmp(argv[i],"--group-id")   && i+1<argc) strncpy(g_cfg.group_id,   argv[++i], sizeof(g_cfg.group_id)  -1);
        else if (!strcmp(argv[i],"--stats-interval") && i+1<argc) g_cfg.stats_interval_sec = atol(argv[++i]);
        else if (!strcmp(argv[i],"--drop-unmapped"))  g_cfg.drop_unmapped      = 1;
        else if (!strcmp(argv[i],"--convert-ist"))    g_cfg.convert_ist_to_utc  = 1;
        else if (!strcmp(argv[i],"--debug"))          g_cfg.debug_logging      = 1;
        else if (!strcmp(argv[i],"--stats-file") && i+1<argc) strncpy(g_cfg.stats_file, argv[++i], sizeof(g_cfg.stats_file)-1);
        else if (!strcmp(argv[i],"--test-utid")      && i+1<argc) strncpy(g_cfg.test_utid_filter, argv[++i], sizeof(g_cfg.test_utid_filter)-1);
        else if (!strcmp(argv[i],"--print-nbr-utid"))    g_cfg.print_nbr_utid     = 1;
        else if (!strcmp(argv[i],"--nbr-type")    && i+1<argc) strncpy(g_cfg.nbr_type, argv[++i], sizeof(g_cfg.nbr_type)-1);
        else if (!strcmp(argv[i],"--ipv6-warmup-ms") && i+1<argc) g_cfg.ipv6_warmup_timeout_ms = atol(argv[++i]);
        else if (!strcmp(argv[i],"--ipv6-unknown-restricted") && i+1<argc) g_cfg.ipv6_unknown_restricted = atoi(argv[++i]);
        else if (!strcmp(argv[i],"--help") || !strcmp(argv[i],"-h")) { usage(argv[0]); exit(0); }
        else if (!strcmp(argv[i],"--version") || !strcmp(argv[i],"-V")) {
            printf("ipdr-generator %s\n", BUILD_VERSION);
            printf("built %s on %s\n", BUILD_DATE, BUILD_HOST);
            exit(0);
        }
        else { fprintf(stderr, "[IPDR] Unknown option: %s\n", argv[i]); usage(argv[0]); exit(1); }
    }
}

/* ================================================================
 * Main
 * ================================================================ */

int main(int argc, char *argv[]) {
    signal(SIGINT,  sig_handler);
    signal(SIGTERM, sig_handler);
    signal(SIGUSR1, sig_usr1);

    load_config(argc, argv);

    fprintf(stderr, "[IPDR] IPDR Producer starting\n");
    fprintf(stderr, "[IPDR]   version:    %s (built %s on %s)\n",
            BUILD_VERSION, BUILD_DATE, BUILD_HOST);
    fprintf(stderr, "[IPDR]   brokers:    %s\n", g_cfg.brokers);
    fprintf(stderr, "[IPDR]   flow topic: %s\n", g_cfg.flow_topic);
    fprintf(stderr, "[IPDR]   nbr topic:  %s\n", g_cfg.nbr_topic);
    fprintf(stderr, "[IPDR]   ipdr topic: %s\n", g_cfg.ipdr_topic);
    if (g_cfg.test_utid_filter[0])
        fprintf(stderr, "[IPDR]   test-utid filter: %s (per-UTID debug logs enabled)\n",
                g_cfg.test_utid_filter);
    fprintf(stderr, "[IPDR]   buf timeout:%ldms  drop_unmapped:%s  convert_ist:%s\n",
        g_cfg.flow_buffer_timeout_ms,
        g_cfg.drop_unmapped      ? "yes" : "no",
        g_cfg.convert_ist_to_utc ? "yes" : "no");
    fprintf(stderr, "[IPDR]   ipv6 warmup:%ldms  unknown_restricted:%d\n",
        g_cfg.ipv6_warmup_timeout_ms, g_cfg.ipv6_unknown_restricted);
    fprintf(stderr, "[IPDR]   nbr type: %s\n",
        g_cfg.nbr_type[0] ? g_cfg.nbr_type : "auto-detect");

    /* Open CSV stats file */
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

    fbuf_init();

    if (setup_consumer() != 0) return 1;
    if (setup_producer() != 0) return 1;

    fprintf(stderr, "[IPDR] Running  (Ctrl-C to stop)\n");

    int64_t last_stats   = mono_ms();
    int64_t last_cleanup = mono_ms();
    int64_t last_expire  = mono_ms();

    while (!g_shutdown) {
        rd_kafka_message_t *msg = rd_kafka_consumer_poll(g_consumer, 100);

        if (msg) {
            if (!msg->err) {
                const char *topic = rd_kafka_topic_name(msg->rkt);
                if (strcmp(topic, g_cfg.flow_topic) == 0)
                    handle_flow(msg->payload, msg->len, msg->key, msg->key_len);
                else if (strcmp(topic, g_cfg.nbr_topic) == 0)
                    handle_nbr(msg->payload, msg->len, msg->key, msg->key_len);
                else {
                    static int dumped = 0;
                    if (dumped++ < 5)
                        fprintf(stderr,
                            "[IPDR] unmatched topic msg: got='%s' (len=%zu) "
                            "flow_cfg='%s' (len=%zu) nbr_cfg='%s' (len=%zu)\n",
                            topic, strlen(topic),
                            g_cfg.flow_topic, strlen(g_cfg.flow_topic),
                            g_cfg.nbr_topic,  strlen(g_cfg.nbr_topic));
                }
            } else if (msg->err != RD_KAFKA_RESP_ERR__PARTITION_EOF) {
                fprintf(stderr, "[KAFKA_ERR] %s\n", rd_kafka_message_errstr(msg));
            }
            rd_kafka_message_destroy(msg);
        }

        rd_kafka_poll(g_producer, 0);  /* drain delivery reports */

        int64_t now = mono_ms();

        if (g_print_stats) {
            g_print_stats = 0;
            print_stats();
        }
        if (now - last_stats >= g_cfg.stats_interval_sec * 1000LL) {
            print_stats();
            last_stats = now;
        }
        /* Expire buffered flows frequently — IPv6 warmup window can be small. */
        if (now - last_expire >= 2000LL) {
            expire_buffered_flows();
            last_expire = now;
        }
        if (now - last_cleanup >= g_cfg.cleanup_interval_sec * 1000LL) {
            nbr_cleanup(wall_ms() - NBR_MAX_AGE_MS);
            last_cleanup = now;
        }
    }

    fprintf(stderr, "[IPDR] Shutdown: flushing buffer and producer...\n");
    g_cfg.flow_buffer_timeout_ms = 0;  /* expire everything immediately */
    expire_buffered_flows();

    rd_kafka_flush(g_producer, 15000);
    print_stats();

    rd_kafka_topic_destroy(g_out_topic);
    rd_kafka_consumer_close(g_consumer);
    rd_kafka_destroy(g_consumer);
    rd_kafka_destroy(g_producer);
    free(g_fbuf);

    if (g_stats_fp) fclose(g_stats_fp);

    return 0;
}
