#pragma once

#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>

/* Binary flow record produced by flow-agg (packed, all multi-byte fields big-endian) */
typedef struct __attribute__((packed)) {
    uint8_t  version;        /* Always 1 */
    uint8_t  record_type;    /* 1 = FLOW_RECORD */
    uint8_t  flags;          /* Reserved */
    uint8_t  utid[12];       /* 12-byte User Terminal ID */
    uint8_t  l3v;            /* IP version: 4 or 6 */
    uint8_t  proto;          /* IP protocol (6=TCP, 17=UDP, 1=ICMP, 58=ICMPv6) */
    uint8_t  src_ip[16];     /* IPv4: address in first 4 bytes; IPv6: all 16 */
    uint8_t  dst_ip[16];
    uint16_t src_port;       /* Network byte order */
    uint16_t dst_port;
    uint64_t first_ts_ns;    /* Big-endian nanoseconds since epoch */
    uint64_t last_ts_ns;
    uint64_t bytes_fwd;      /* Big-endian */
    uint32_t pkts_fwd;
    uint64_t bytes_rev;
    uint32_t pkts_rev;
    uint8_t  tcp_flags_seen;
    uint8_t  dscp;
    uint8_t  export_reason;  /* 1=inactive_timeout, 2=fin_rst, 3=active_timeout */
    uint8_t  sni_len;        /* Always 0 (SNI parsing disabled) */
} binary_flow_record_v1_t;

#define BINARY_FLOW_RECORD_MIN_SIZE  sizeof(binary_flow_record_v1_t)
#define BINARY_FLOW_RECORD_VERSION   1
#define BINARY_FLOW_RECORD_TYPE_FLOW 1

/* Parsed NBR record (stored in hash table) */
typedef struct {
    char     event_type[16];  /* "NBR_CREATED" or "NBR_DELETED" */
    char     private_ip[46];
    int      private_prefix;
    int      private_port;
    char     public_ip[46];
    int      public_prefix;
    int      public_port;
    char     protocol[16];    /* "TCP", "UDP", "ICMP" */
    uint64_t timestamp_ms;    /* nanoseconds / 1,000,000 */
    int      restricted;      /* 0 or 1 */
} nbr_record_t;

/* Buffered flow record (waiting for NBR match or timeout) */
typedef struct {
    char     utid_hex[25];    /* 24 hex chars + NUL */
    uint8_t  l3v;
    uint8_t  proto;
    char     src_ip[46];
    char     dst_ip[46];
    uint16_t src_port;
    uint16_t dst_port;
    int64_t  start_ts_ms;
    int64_t  end_ts_ms;
    uint64_t bytes_fwd;
    uint64_t bytes_rev;
    uint32_t pkts_fwd;
    uint32_t pkts_rev;
    uint64_t buffer_time_ms;  /* Monotonic ms when buffered (uint64 to match mono_ms()) */
    int      active;          /* 1 = in use */
} buffered_flow_t;

/* Number of private-IP hash buckets per nbr_entry_t.
 * G-02: O(1) host-binding lookup; must be a power of 2 (used with bitwise AND). */
#define NBR_PRIV_BUCKETS  1024

/* Live NAT binding stored in per-UTID hash table.
 *
 * G-02: The flat per-field layout is replaced by embedding the full
 *       nbr_record_t by value.  Host (/32, /128) bindings are stored in
 *       nbr_entry_t.priv_buckets[]; non-host CIDRs go in cidr_list.
 *
 * G-03: Tombstone semantics — NBR_DELETED sets `deleted` = 1 and records
 *       the wall-clock deletion time in `deleted_ts_ms`.  The binding is kept
 *       until nbr_sweep_tombstones() removes it after NBR_TOMBSTONE_AGE_MS
 *       (5 min), so flows arriving just after a delete event can still be
 *       matched.  The old flat address/port fields are removed; use
 *       rec.timestamp_ms for the creation timestamp instead.
 */
typedef struct nbr_binding {
    nbr_record_t         rec;          /**< Full embedded NBR record (addresses,
                                            ports, protocol, timestamp, restricted). */
    int                  deleted;      /**< 1 = tombstoned (NBR_DELETED received). */
    uint64_t             deleted_ts_ms;/**< Wall-clock ms when tombstoned; 0 if active. */
    struct nbr_binding  *next;         /**< Next binding in priv_bucket or cidr_list chain. */
} nbr_binding_t;

/* NBR match result — points into the live binding table. */
typedef struct {
    const nbr_record_t *nbr_created;
    const nbr_record_t *nbr_deleted;
    char direction[12];            /* "outbound" or "inbound" */
} nbr_match_t;
