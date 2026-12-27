/* Independent C99 consumer. Link with the release shared library only. */
#ifndef _WIN32
#define _POSIX_C_SOURCE 200809L
#endif
#include "softverbs.h"
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#else
#include <dirent.h>
#include <pthread.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#endif

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "FAIL line %d %s\n", __LINE__, #expr); exit(1); \
} } while (0)
#define EXPECT(expr, expected) do { int32_t rc_ = (expr); if (rc_ != (expected)) { \
    fprintf(stderr, "FAIL line %d %s returned %d (%s), expected %d\n", \
            __LINE__, #expr, (int)rc_, sv_strerror(rc_), (int)(expected)); exit(1); \
} } while (0)
#define OK(expr) EXPECT(expr, SV_OK)
#define COUNT(array) ((uint32_t)(sizeof(array) / sizeof((array)[0])))

static void pause_ms(unsigned ms) {
#ifdef _WIN32
    Sleep(ms);
#else
    struct timespec t = { ms / 1000u, (long)(ms % 1000u) * 1000000L };
    CHECK(nanosleep(&t, NULL) == 0);
#endif
}

static double clock_ms(void) {
#ifdef _WIN32
    LARGE_INTEGER freq, now;
    CHECK(QueryPerformanceFrequency(&freq) && QueryPerformanceCounter(&now));
    return 1000.0 * (double)now.QuadPart / (double)freq.QuadPart;
#else
    struct timespec now;
    CHECK(clock_gettime(CLOCK_MONOTONIC, &now) == 0);
    return 1000.0 * (double)now.tv_sec + (double)now.tv_nsec / 1e6;
#endif
}

static void layout(void) {
    CHECK(sv_abi_version() == SV_ABI_VERSION);
    CHECK(sizeof(void *) == 8 && sizeof(sv_context) == 8 && sizeof(sv_mr) == 8);
    CHECK(sizeof(sv_cq) == 8 && sizeof(sv_qp) == 8);
    CHECK(sizeof(sv_wr) == 72 && sizeof(sv_sge) == 24 && sizeof(sv_wc) == 40);
#define AT(type, field, offset) CHECK(offsetof(type, field) == offset)
    AT(sv_wr, wr_id, 0); AT(sv_wr, local_mr, 8); AT(sv_wr, local_offset, 16);
    AT(sv_wr, remote_mr, 24); AT(sv_wr, remote_offset, 32);
    AT(sv_wr, compare_add, 40); AT(sv_wr, swap, 48); AT(sv_wr, len, 56);
    AT(sv_wr, opcode, 60); AT(sv_wr, immediate, 64); AT(sv_wr, reserved, 68);
    AT(sv_sge, mr, 0); AT(sv_sge, offset, 8); AT(sv_sge, len, 16); AT(sv_sge, reserved, 20);
    AT(sv_wc, wr_id, 0); AT(sv_wc, qp, 8); AT(sv_wc, opcode, 16); AT(sv_wc, status, 20);
    AT(sv_wc, bytes, 24); AT(sv_wc, flags, 28); AT(sv_wc, immediate, 32); AT(sv_wc, reserved, 36);
#undef AT
    for (int i = SV_PANIC; i <= SV_BAD_OPCODE; i++) {
        CHECK(sv_strerror(i) && strlen(sv_strerror(i)) != 0);
        CHECK(strcmp(sv_strerror(i), sv_strerror(999)) != 0);
    }
#ifdef _WIN32
    puts("PASS Windows x86_64 MinGW-w64 C99 softverbs.dll");
#else
    puts("PASS Linux x86_64 GCC C99 libsoftverbs.so");
#endif
    puts("PASS ABI v1 handles=8 wr=72 sge=24 wc=40 all offsets and status strings");
}

typedef struct {
    sv_context ctx;
    sv_cq tx, rx;
    sv_qp qp;
    sv_mr local, remote;
} pair;

static pair setup(sv_context ctx, uint32_t tx, uint32_t rx, uint32_t access) {
    pair p = { 0 };
    p.ctx = ctx;
    OK(sv_create_cq(ctx, tx, &p.tx));
    if (rx != 0) {
        OK(sv_create_cq(ctx, rx, &p.rx));
    } else {
        p.rx = p.tx;
    }
    OK(sv_create_qp(ctx, p.tx, p.rx, &p.qp));
    OK(sv_reg_mr(ctx, 1024, SV_LOCAL_WRITE, &p.local));
    OK(sv_reg_remote_mr(ctx, 1024, access, &p.remote));
    return p;
}

static void cleanup(pair p) {
    OK(sv_destroy_qp(p.ctx, p.qp));
    EXPECT(sv_destroy_qp(p.ctx, p.qp), SV_INVALID_HANDLE);
    OK(sv_destroy_cq(p.ctx, p.tx));
    if (p.rx != p.tx) OK(sv_destroy_cq(p.ctx, p.rx));
    OK(sv_dereg_mr(p.ctx, p.remote));
    OK(sv_dereg_mr(p.ctx, p.local));
    OK(sv_close(p.ctx));
    EXPECT(sv_close(p.ctx), SV_INVALID_HANDLE);
}

static sv_wr request(pair p, uint32_t op, uint64_t id) {
    sv_wr w = { 0 };
    w.wr_id = id; w.opcode = op; w.len = 8;
    w.local_mr = p.local; w.remote_mr = p.remote;
    return w;
}

static void check_wc(sv_wc wc, sv_qp qp, sv_wr w, int status) {
    CHECK(wc.qp == qp && wc.wr_id == w.wr_id && wc.opcode == w.opcode);
    CHECK(wc.status == status && wc.bytes == (status == SV_OK ? w.len : 0));
    CHECK(wc.flags == 0 && wc.immediate == 0 && wc.reserved == 0);
}

static void single(pair p, sv_wr w, int status) {
    sv_wc wc;
    OK(sv_post_send(p.ctx, p.qp, &w));
    OK(sv_wait_cq(p.ctx, p.tx, 0, &wc));
    check_wc(wc, p.qp, w, status);
}

static uint64_t word(pair p, uint64_t offset) {
    uint64_t value;
    OK(sv_mr_read(p.ctx, p.local, offset, &value, sizeof(value)));
    return value;
}

static void two_process(void) {
    char name[64];
    sv_context ctx = 0;
#ifdef _WIN32
    WCHAR path[32768], args[256];
    STARTUPINFOW start = { 0 };
    PROCESS_INFORMATION peer;
    DWORD code;
    start.cb = sizeof(start);
    CHECK(GetModuleFileNameW(NULL, path, COUNT(path)) > 0);
    snprintf(name, sizeof(name), "ffi_c99_%lu", (unsigned long)GetCurrentProcessId());
    CHECK(swprintf(args, COUNT(args), L"softverbs-c99.exe --serve %hs", name) > 0);
    CHECK(CreateProcessW(path, args, NULL, NULL, FALSE, 0, NULL, NULL, &start, &peer));
    CHECK(CloseHandle(peer.hThread));
#else
    int code;
    snprintf(name, sizeof(name), "ffi_c99_%ld", (long)getpid());
    pid_t child = fork();
    CHECK(child >= 0);
    if (child == 0) {
        execl("/proc/self/exe", "softverbs-c99", "--serve", name, (char *)NULL);
        _exit(127);
    }
#endif
    for (int i = 0; i < 500; i++) {
        int32_t rc = sv_open_shm(name, (uint32_t)strlen(name), &ctx);
        if (rc == SV_OK) break;
        CHECK(rc == SV_IO);
        pause_ms(10);
    }
    CHECK(ctx != 0);
    sv_mr invalid = 0;
    EXPECT(sv_reg_remote_mr(ctx, 8, SV_ACCESS_ALL, &invalid), SV_REMOTE_ACCESS);
    CHECK(!invalid);
    pair p = setup(ctx, 4, 0, SV_LOCAL_WRITE | SV_REMOTE_READ | SV_REMOTE_WRITE);
    sv_wr recv = request(p, SV_RECV, UINT64_MAX);
    sv_wr send = request(p, SV_SEND, UINT64_MAX - 1);
    sv_wr read = request(p, SV_READ, 3);
    sv_wc wc;
    uint64_t original = UINT64_C(0x123456789abcdef0);
    OK(sv_mr_write(ctx, p.local, 0, &original, sizeof(original)));
    OK(sv_post_recv(ctx, p.qp, &recv));
    single(p, send, SV_OK);
    OK(sv_wait_cq(ctx, p.rx, 0, &wc));
    check_wc(wc, p.qp, recv, SV_OK);
    read.local_offset = 8;
    single(p, read, SV_OK);
    CHECK(word(p, 8) == original);
    cleanup(p);
#ifdef _WIN32
    CHECK(WaitForSingleObject(peer.hProcess, 5000) == WAIT_OBJECT_0);
    CHECK(GetExitCodeProcess(peer.hProcess, &code) && code == 0);
    CHECK(CloseHandle(peer.hProcess));
#else
    CHECK(waitpid(child, &code, 0) == child && WIFEXITED(code) && WEXITSTATUS(code) == 0);
#endif
    puts("PASS two-process SRD2/SHM peer access ceiling SEND RECV READ FIN");
}

static void data_path(void) {
    sv_context c;
    OK(sv_open(&c));
    pair p = setup(c, 16, 4, SV_ACCESS_ALL);
    uint64_t data[] = { UINT64_C(0xfedcba9876543210), 42, 81 };
    OK(sv_mr_write(c, p.local, 0, data, sizeof(data)));
    sv_wr recv[] = { request(p, SV_RECV, 110), request(p, SV_RECV, 111) };
    recv[0].remote_offset = 40;
    recv[1].remote_offset = 48;
    OK(sv_post_recv_batch(c, p.qp, recv, COUNT(recv)));
    EXPECT(sv_dereg_mr(c, p.remote), SV_INVALID_STATE);
    EXPECT(sv_destroy_qp(c, p.qp), SV_INVALID_STATE);
    EXPECT(sv_destroy_cq(c, p.rx), SV_INVALID_STATE);
    sv_wr wr[] = {
        request(p, SV_WRITE, 10), request(p, SV_CAS, 11), request(p, SV_CAS, 12),
        request(p, SV_FAA, 13), request(p, SV_SEND, 14), request(p, SV_WRITE_WITH_IMM, 15),
        request(p, SV_READ, 16), request(p, SV_READ, 17), request(p, SV_READ, 18),
        request(p, SV_READ, 19), request(p, SV_SEND, 20)
    };
    wr[1].local_offset = 24; wr[1].compare_add = 1; wr[1].swap = 2;
    wr[2].local_offset = 32; wr[2].compare_add = data[0]; wr[2].swap = UINT64_MAX;
    wr[3].local_offset = 40; wr[3].compare_add = 7;
    wr[4].local_offset = 8;
    wr[5].local_offset = 16; wr[5].remote_offset = 8; wr[5].immediate = 0xfeedbeefu;
    wr[6].local_offset = 48;
    wr[7].local_offset = 56; wr[7].remote_offset = 8;
    wr[8].local_offset = 64; wr[8].remote_offset = 40;
    wr[9].local_offset = 72; wr[9].remote_offset = 48;
    OK(sv_post_send_batch(c, p.qp, wr, COUNT(wr)));
    EXPECT(sv_destroy_qp(c, p.qp), SV_INVALID_STATE);
    sv_wc wc[16];
    uint32_t n;
    OK(sv_poll_cq(c, p.tx, wc, 3, &n)); CHECK(n == 3);
    OK(sv_poll_cq(c, p.tx, wc + 3, COUNT(wc) - 3, &n)); CHECK(n == COUNT(wr) - 3);
    for (unsigned i = 0; i < COUNT(wr); i++) {
        check_wc(wc[i], p.qp, wr[i], i == 10 ? SV_RNR : SV_OK);
    }
    OK(sv_poll_cq(c, p.rx, wc, COUNT(wc), &n)); CHECK(n == 2);
    check_wc(wc[0], p.qp, recv[0], SV_OK);
    CHECK(wc[1].qp == p.qp && wc[1].wr_id == 111 && wc[1].opcode == SV_RECV);
    CHECK(wc[1].status == SV_OK && wc[1].bytes == 8 && wc[1].flags == SV_WC_WITH_IMM);
    CHECK(wc[1].immediate == 0xfeedbeefu);
    CHECK(word(p, 24) == data[0] && word(p, 32) == data[0]);
    CHECK(word(p, 40) == UINT64_MAX && word(p, 48) == 6);
    CHECK(word(p, 56) == 81 && word(p, 64) == 42 && word(p, 72) == 0);
    OK(sv_poll_cq(c, p.rx, wc, 1, &n)); CHECK(n == 0);

    /* Gather two non-contiguous ranges and scatter into different peer MRs. */
    sv_mr other;
    OK(sv_reg_remote_mr(c, 8, SV_ACCESS_ALL, &other));
    sv_sge sg[] = { {p.local, 16, 3, 0}, {p.local, 0, 5, 0} };
    sv_sge dst[] = { {other, 0, 4, 0}, {p.remote, 0, 4, 0} };
    OK(sv_post_recvv(c, p.qp, 200, dst, COUNT(dst)));
    EXPECT(sv_dereg_mr(c, other), SV_INVALID_STATE);
    OK(sv_post_sendv(c, p.qp, &wr[4], sg, COUNT(sg)));
    OK(sv_wait_cq(c, p.tx, 0, wc)); check_wc(wc[0], p.qp, wr[4], SV_OK);
    OK(sv_wait_cq(c, p.rx, 0, wc)); CHECK(wc[0].wr_id == 200 && wc[0].bytes == 8);
    sv_wr rd = request(p, SV_READ, 201);
    rd.remote_mr = other; rd.len = 4; rd.local_offset = 80;
    single(p, rd, SV_OK);
    rd.remote_mr = p.remote; rd.local_offset = 84;
    single(p, rd, SV_OK);
    unsigned char actual[8];
    OK(sv_mr_read(c, p.local, 80, actual, sizeof(actual)));
    CHECK(memcmp(actual, &data[2], 3) == 0 && memcmp(actual + 3, &data[0], 5) == 0);
    OK(sv_dereg_mr(c, other));
    cleanup(p);
    puts("PASS ordered batch WRITE SEND RECV WRITE_WITH_IMM READ CAS hit/miss FAA wrap RNR multi-MR SGE");
}

static void boundaries(void) {
    sv_context c, foreign;
    EXPECT(sv_open(NULL), SV_INVALID_ARGUMENT);
    EXPECT(sv_open_shm("invalid!", 8, &c), SV_INVALID_ARGUMENT);
    EXPECT(sv_serve_shm(NULL, 1, 0), SV_INVALID_ARGUMENT);
    OK(sv_open(&c)); OK(sv_open(&foreign));
    pair p = setup(c, 16, 2, SV_ACCESS_ALL);
    sv_mr m = 0, ro, blocked, stale, other;
    sv_cq cq = 0;
    sv_qp qp = 0;
    sv_wc wc[16] = { {0} };
    uint32_t n;
    uint64_t data = 47;
    EXPECT(sv_reg_mr(c, 0, 0, &m), SV_LOCAL_LENGTH);
    EXPECT(sv_reg_mr(c, SV_MAX_MR_BYTES + 1, 0, &m), SV_LOCAL_LENGTH);
    EXPECT(sv_reg_mr(c, 8, 16, &m), SV_INVALID_ARGUMENT);
    EXPECT(sv_reg_remote_mr(c, 8, 16, &m), SV_INVALID_ARGUMENT);
    EXPECT(sv_reg_remote_mr(c, 0, 0, &m), SV_LOCAL_LENGTH);
    EXPECT(sv_create_cq(c, 0, &cq), SV_INVALID_ARGUMENT);
    EXPECT(sv_create_cq(c, SV_MAX_CQ_DEPTH + 1, &cq), SV_INVALID_ARGUMENT);
    EXPECT(sv_create_qp(foreign, p.tx, p.rx, &qp), SV_INVALID_HANDLE);
    CHECK(m == 0 && cq == 0 && qp == 0);
    OK(sv_reg_mr(foreign, 8, SV_LOCAL_WRITE, &other));
    EXPECT(sv_mr_write(c, other, 0, &data, 8), SV_INVALID_HANDLE);
    EXPECT(sv_mr_write(c, p.remote, 0, &data, 8), SV_INVALID_HANDLE);
    EXPECT(sv_mr_write(c, p.local, 0, NULL, 8), SV_INVALID_ARGUMENT);
    EXPECT(sv_mr_read(c, p.local, 0, NULL, 8), SV_INVALID_ARGUMENT);
    EXPECT(sv_mr_read(c, p.local, UINT64_MAX, &data, 8), SV_LOCAL_LENGTH);
    EXPECT(sv_mr_write(c, p.local, 1017, &data, 8), SV_LOCAL_LENGTH);
    OK(sv_mr_write(c, p.local, 1024, NULL, 0));
    OK(sv_mr_read(c, p.local, 1024, NULL, 0));
    OK(sv_reg_mr(c, 8, 0, &ro));
    EXPECT(sv_mr_write(c, ro, 0, &data, 8), SV_LOCAL_ACCESS);
    CHECK(data == 47);
    OK(sv_reg_remote_mr(c, 8, SV_REMOTE_READ, &blocked));
    OK(sv_reg_remote_mr(c, 8, SV_ACCESS_ALL, &stale));
    OK(sv_dereg_mr(c, stale));
    EXPECT(sv_dereg_mr(c, stale), SV_INVALID_HANDLE);
    OK(sv_reg_remote_mr(c, 8, SV_ACCESS_ALL, &m));
    CHECK(m != stale);
    sv_wr bad[12];
    for (unsigned i = 0; i < COUNT(bad); i++) bad[i] = request(p, SV_FAA, 1000 + i);
    bad[0].local_offset = 1;
    bad[1].remote_offset = 1;
    bad[2].local_offset = UINT64_MAX - 7;
    bad[3].remote_offset = UINT64_MAX - 7;
    bad[4].remote_mr = blocked;
    bad[5].local_mr = ro;
    bad[6].len = 4;
    bad[7].remote_mr = stale;
    bad[8].local_mr = other;
    bad[9].opcode = SV_WRITE; bad[9].remote_mr = blocked;
    bad[10].remote_mr = p.local;
    bad[11].compare_add = 9;
    const int statuses[] = {
        SV_LOCAL_LENGTH, SV_REMOTE_ACCESS, SV_LOCAL_LENGTH, SV_REMOTE_ACCESS,
        SV_REMOTE_ACCESS, SV_LOCAL_ACCESS, SV_LOCAL_LENGTH, SV_REMOTE_ACCESS,
        SV_LOCAL_ACCESS, SV_REMOTE_ACCESS, SV_REMOTE_ACCESS, SV_OK
    };
    OK(sv_post_send_batch(c, p.qp, bad, COUNT(bad)));
    EXPECT(sv_poll_cq(c, p.tx, NULL, 1, &n), SV_INVALID_ARGUMENT);
    EXPECT(sv_poll_cq(c, p.tx, wc, 1, NULL), SV_INVALID_ARGUMENT);
    EXPECT(sv_poll_cq(c, p.tx, wc, 0, &n), SV_INVALID_ARGUMENT);
    EXPECT(sv_wait_cq(c, p.tx, 0, NULL), SV_INVALID_ARGUMENT);
    OK(sv_poll_cq(c, p.tx, wc, COUNT(wc), &n)); CHECK(n == COUNT(bad));
    for (unsigned i = 0; i < n; i++) check_wc(wc[i], p.qp, bad[i], statuses[i]);
    CHECK(word(p, 0) == 0);
    single(p, request(p, SV_READ, 21), SV_OK);
    CHECK(word(p, 0) == 9);
    EXPECT(sv_post_send(c, p.qp, NULL), SV_INVALID_ARGUMENT);
    EXPECT(sv_post_send_batch(c, p.qp, bad, 0), SV_INVALID_ARGUMENT);
    EXPECT(sv_post_send_batch(c, p.qp, bad, SV_MAX_BATCH + 1), SV_INVALID_ARGUMENT);
    EXPECT(sv_post_recv_batch(c, p.qp, bad, 1), SV_BAD_OPCODE);
    EXPECT(sv_post_recvv(c, p.qp, 0, NULL, 1), SV_INVALID_ARGUMENT);
    EXPECT(sv_post_sendv(c, p.qp, bad, NULL, SV_MAX_SGE + 1), SV_INVALID_ARGUMENT);
    bad[0].opcode = 0xffff0101u;
    EXPECT(sv_post_send(c, p.qp, bad), SV_BAD_OPCODE);
    bad[0].reserved = 1;
    EXPECT(sv_post_send(c, p.qp, bad), SV_INVALID_ARGUMENT);
    sv_wr recv[] = {request(p, SV_RECV, 11), request(p, SV_RECV, 12)};
    recv[1].remote_mr = blocked;
    EXPECT(sv_post_recv_batch(c, p.qp, recv, 2), SV_REMOTE_ACCESS);
    single(p, request(p, SV_SEND, 22), SV_RNR);
    OK(sv_dereg_mr(c, m));
    OK(sv_dereg_mr(c, ro));
    OK(sv_dereg_mr(c, blocked));
    OK(sv_close(foreign));
    cleanup(p);
    EXPECT(sv_mr_read(c, p.local, 0, &data, 8), SV_INVALID_HANDLE);
    EXPECT(sv_wait_cq(c, p.tx, 0, wc), SV_INVALID_HANDLE);
    EXPECT(sv_post_send(c, p.qp, bad + 1), SV_INVALID_HANDLE);
    puts("PASS permissions, alignment, overflow, NULL, reserved bits, bad opcode, stale and cross-context handles");
}

static void fragmented(void) {
    sv_context c;
    sv_cq cq;
    sv_qp qp;
    sv_wr wr = {0};
    sv_wc wc;
    const uint32_t size = SV_MAX_TRANSFER;
    unsigned char *data = malloc(size);
    CHECK(data != NULL);
    OK(sv_open(&c));
    OK(sv_create_cq(c, 2, &cq));
    OK(sv_create_qp(c, cq, cq, &qp));
    OK(sv_reg_mr(c, SV_MAX_MR_BYTES, SV_LOCAL_WRITE, &wr.local_mr));
    OK(sv_reg_remote_mr(c, size, SV_ACCESS_ALL, &wr.remote_mr));
    for (uint32_t i = 0; i < size; i++) data[i] = (unsigned char)(i * 11 + i / 1024);
    OK(sv_mr_write(c, wr.local_mr, 0, data, size));
    wr.len = size;
    wr.opcode = SV_WRITE;
    sv_wr batch[] = { wr, wr };
    EXPECT(sv_post_send_batch(c, qp, batch, COUNT(batch)), SV_LOCAL_LENGTH);
    EXPECT(sv_wait_cq(c, cq, 0, &wc), SV_TIMEOUT);
    OK(sv_post_send(c, qp, &wr));
    OK(sv_wait_cq(c, cq, 0, &wc)); check_wc(wc, qp, wr, SV_OK);
    wr.opcode = SV_READ;
    wr.local_offset = size;
    OK(sv_post_send(c, qp, &wr));
    OK(sv_wait_cq(c, cq, 0, &wc)); check_wc(wc, qp, wr, SV_OK);
    memset(data, 0, size);
    OK(sv_mr_read(c, wr.local_mr, size, data, size));
    for (uint32_t i = 0; i < size; i++) CHECK(data[i] == (unsigned char)(i * 11 + i / 1024));
    free(data);
    OK(sv_close(c));
    puts("PASS 4 MiB fragmented WRITE and READ, 8 MiB MR, oversize aggregate rejected");
}

static void pressure(void) {
    sv_context c;
    sv_wc wc[SV_MAX_BATCH];
    uint32_t n;
    OK(sv_open(&c));
    pair p = setup(c, 2, 1, SV_ACCESS_ALL);
    sv_wr recv[] = {request(p, SV_RECV, 11), request(p, SV_RECV, 12)};
    sv_wr send = request(p, SV_SEND, 20);
    sv_wr add = request(p, SV_FAA, 21);
    sv_wr read = request(p, SV_READ, 22);
    add.compare_add = 1;
    OK(sv_post_recv_batch(c, p.qp, recv, COUNT(recv)));
    OK(sv_post_send(c, p.qp, &send));
    OK(sv_post_send(c, p.qp, &add));
    EXPECT(sv_post_send(c, p.qp, &add), SV_QUEUE_FULL);
    OK(sv_poll_cq(c, p.tx, wc, COUNT(wc), &n)); CHECK(n == 2);
    sv_wr both[] = { add, send };
    EXPECT(sv_post_send_batch(c, p.qp, both, COUNT(both)), SV_QUEUE_FULL);
    single(p, read, SV_OK);
    CHECK(word(p, 0) == 1);
    OK(sv_wait_cq(c, p.rx, 0, wc)); check_wc(wc[0], p.qp, recv[0], SV_OK);
    single(p, send, SV_OK);
    OK(sv_wait_cq(c, p.rx, 0, wc)); check_wc(wc[0], p.qp, recv[1], SV_OK);
    cleanup(p);

    OK(sv_open(&c));
    p = setup(c, 128, 0, SV_ACCESS_ALL);
    sv_wr a[SV_MAX_BATCH], b[SV_MAX_BATCH];
    for (unsigned i = 0; i < COUNT(a); i++) {
        a[i] = request(p, SV_RECV, i); b[i] = request(p, SV_SEND, i + 100);
    }
    OK(sv_post_recv_batch(c, p.qp, a, COUNT(a)));
    EXPECT(sv_post_recv(c, p.qp, a), SV_QUEUE_FULL);
    OK(sv_post_send_batch(c, p.qp, b, COUNT(b)));
    EXPECT(sv_post_send(c, p.qp, b), SV_QUEUE_FULL);
    OK(sv_poll_cq(c, p.tx, wc, COUNT(wc), &n)); CHECK(n == COUNT(b));
    for (unsigned i = 0; i < n; i++) check_wc(wc[i], p.qp, b[i], SV_OK);
    OK(sv_poll_cq(c, p.rx, wc, COUNT(wc), &n)); CHECK(n == COUNT(a));
    for (unsigned i = 0; i < n; i++) check_wc(wc[i], p.qp, a[i], SV_OK);
    cleanup(p);
    puts("PASS TX/RX pressure preserves payload and receive credits, 64-WR batches, shared-CQ FIFO");
}

#ifdef _WIN32
typedef HANDLE thread_id;
#define THREAD_FN DWORD WINAPI
#else
typedef pthread_t thread_id;
#define THREAD_FN void *
#endif

typedef struct {
    sv_context ctx;
    sv_cq cq;
    int32_t status;
    sv_wc wc;
} waiter;

static THREAD_FN wait_one(void *arg) {
    waiter *w = arg;
    w->status = sv_wait_cq(w->ctx, w->cq, 5000, &w->wc);
    return 0;
}

static thread_id start_waiter(waiter *w, sv_context c, sv_cq cq) {
    thread_id t;
    w->ctx = c; w->cq = cq;
#ifdef _WIN32
    t = CreateThread(NULL, 0, wait_one, w, 0, NULL);
    CHECK(t != NULL);
#else
    CHECK(pthread_create(&t, NULL, wait_one, w) == 0);
#endif
    return t;
}

static void join_waiter(thread_id t) {
#ifdef _WIN32
    CHECK(WaitForSingleObject(t, 6000) == WAIT_OBJECT_0);
    CHECK(CloseHandle(t));
#else
    CHECK(pthread_join(t, NULL) == 0);
#endif
}

static void concurrent(void) {
    sv_context c;
    sv_cq unused;
    sv_wc wc = {0};
    OK(sv_open(&c));
    pair p = setup(c, 4, 4, SV_ACCESS_ALL);
    sv_wr send = request(p, SV_WRITE_WITH_IMM, 121);
    sv_wr recv = request(p, SV_RECV, 120);
    wc.wr_id = 100;
    EXPECT(sv_wait_cq(c, p.tx, 0, &wc), SV_TIMEOUT);
    double start = clock_ms();
    EXPECT(sv_wait_cq(c, p.tx, 10, &wc), SV_TIMEOUT);
    double elapsed = clock_ms() - start;
    CHECK(elapsed >= 9 && elapsed < 2000 && wc.wr_id == 100);
    waiter w[4];
    thread_id threads[4];
    OK(sv_post_recv(c, p.qp, &recv));
    threads[0] = start_waiter(&w[0], c, p.tx);
    threads[1] = start_waiter(&w[1], c, p.rx);
    pause_ms(25);
    OK(sv_post_send(c, p.qp, &send));
    join_waiter(threads[0]); join_waiter(threads[1]);
    CHECK(w[0].status == SV_OK && w[1].status == SV_OK);
    check_wc(w[0].wc, p.qp, send, SV_OK);
    CHECK(w[1].wc.wr_id == 120 && w[1].wc.flags == SV_WC_WITH_IMM && w[1].wc.immediate == 0);
    OK(sv_create_cq(c, 1, &unused));
    threads[0] = start_waiter(&w[0], c, unused);
    pause_ms(25);
    OK(sv_destroy_cq(c, unused));
    join_waiter(threads[0]);
    CHECK(w[0].status == SV_INVALID_HANDLE);
    OK(sv_post_recv(c, p.qp, &recv));
    for (unsigned i = 0; i < COUNT(threads); i++) threads[i] = start_waiter(&w[i], c, p.tx);
    pause_ms(25);
    start = clock_ms();
    OK(sv_close(c));
    for (unsigned i = 0; i < COUNT(threads); i++) {
        join_waiter(threads[i]); CHECK(w[i].status == SV_INVALID_HANDLE);
    }
    double close_time = clock_ms() - start;
    CHECK(close_time < 2000);
    printf("PASS timeout_ms=%.3f concurrent TX/RX, zero immediate, destroy CQ, close 4 waiters ms=%.3f\n",
           elapsed, close_time);
}

static unsigned resources(void) {
#ifdef _WIN32
    DWORD handles;
    CHECK(GetProcessHandleCount(GetCurrentProcess(), &handles));
    return (unsigned)handles;
#else
    unsigned count = 0;
    DIR *fds = opendir("/proc/self/fd");
    CHECK(fds != NULL);
    while (readdir(fds) != NULL) ++count;
    CHECK(closedir(fds) == 0);
    return count - 3; /* skip directory handle, . and .. */
#endif
}

static void lifecycle(void) {
    unsigned before = resources();
    for (int i = 0; i < 100; i++) {
        sv_context c;
        OK(sv_open(&c));
        pair p = setup(c, 4, 0, SV_ACCESS_ALL);
        sv_wr recv = request(p, SV_RECV, 101);
        OK(sv_post_recv(c, p.qp, &recv));
        OK(sv_close(c));
        EXPECT(sv_close(c), SV_INVALID_HANDLE);
    }
    unsigned after = resources();
    printf("100 forced teardown cycles, process descriptors or handles before=%u after=%u\n", before, after);
    CHECK(after <= before);
}

int main(int argc, char **argv) {
    if (argc == 3 && !strcmp(argv[1], "--serve")) {
        OK(sv_serve_shm(argv[2], (uint32_t)strlen(argv[2]),
                        SV_LOCAL_WRITE | SV_REMOTE_READ | SV_REMOTE_WRITE));
        return 0;
    }
    CHECK(argc == 1);
    layout();
    two_process();
    data_path();
    boundaries();
    fragmented();
    pressure();
    concurrent();
    lifecycle();
    puts("PASS softverbs C99 conformance");
    return 0;
}
