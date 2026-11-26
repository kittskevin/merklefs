/*
 * W3 Small-File Open+Read Storm Benchmark
 *
 * Measures metadata + open() + read() + close() throughput and tail latency
 * across a sharded tree of N small files (default: 10,000 x 8 KiB, 8 threads).
 *
 * Build: cc -O2 -Wall -Wextra -std=c11 -pthread bench/w3_smallfile.c -o bench/.build/w3_smallfile
 */

#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

struct config {
    const char *dir;
    int create_mode;
    int run_mode;
    size_t num_files;
    size_t file_size;
    size_t subdirs;
    size_t threads;
    size_t rounds;
};

struct worker_arg {
    const struct config *cfg;
    size_t tid;
    size_t start_idx;
    size_t end_idx;
    uint64_t *lat_ns;
    size_t ops_done;
    uint64_t bytes_read;
    int err;
};

static inline uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static inline double timeval_ms(struct timeval tv) {
    return (double)tv.tv_sec * 1000.0 + (double)tv.tv_usec / 1000.0;
}

static uint64_t xorshift64(uint64_t *state) {
    uint64_t x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    return x;
}

static int cmp_u64(const void *a, const void *b) {
    uint64_t va = *(const uint64_t *)a;
    uint64_t vb = *(const uint64_t *)b;
    return (va > vb) - (va < vb);
}

static double percentile_us(const uint64_t *sorted_ns, size_t n, double p) {
    if (n == 0) return 0.0;
    double rank = (p / 100.0) * (double)(n - 1);
    size_t idx = (size_t)rank;
    if (idx >= n) idx = n - 1;
    return (double)sorted_ns[idx] / 1000.0;
}

static int make_parent_dir(const char *path) {
    if (mkdir(path, 0755) == 0 || errno == EEXIST) {
        return 0;
    }
    return -1;
}

static int create_dataset(const struct config *cfg) {
    if (make_parent_dir(cfg->dir) != 0) {
        fprintf(stderr, "mkdir(%s) failed: %s\n", cfg->dir, strerror(errno));
        return 1;
    }

    unsigned char *buf = malloc(cfg->file_size);
    if (!buf) {
        perror("malloc");
        return 1;
    }
    for (size_t i = 0; i < cfg->file_size; i++) {
        buf[i] = (unsigned char)((i * 31u + 17u) & 0xffu);
    }

    char path[PATH_MAX];
    for (size_t d = 0; d < cfg->subdirs; d++) {
        snprintf(path, sizeof(path), "%s/d%03zu", cfg->dir, d);
        if (make_parent_dir(path) != 0) {
            fprintf(stderr, "mkdir(%s) failed: %s\n", path, strerror(errno));
            free(buf);
            return 1;
        }
    }

    for (size_t i = 0; i < cfg->num_files; i++) {
        size_t d = i % cfg->subdirs;
        snprintf(path, sizeof(path), "%s/d%03zu/f%06zu.bin", cfg->dir, d, i);
        int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            fprintf(stderr, "open(%s) failed: %s\n", path, strerror(errno));
            free(buf);
            return 1;
        }
        size_t written = 0;
        while (written < cfg->file_size) {
            ssize_t n = write(fd, buf + written, cfg->file_size - written);
            if (n < 0) {
                if (errno == EINTR) continue;
                fprintf(stderr, "write(%s) failed: %s\n", path, strerror(errno));
                close(fd);
                free(buf);
                return 1;
            }
            written += (size_t)n;
        }
        if (close(fd) != 0) {
            fprintf(stderr, "close(%s) failed: %s\n", path, strerror(errno));
            free(buf);
            return 1;
        }
    }

    free(buf);
    fprintf(stderr, "Created %zu files (%zu bytes each) across %zu subdirs in %s\n",
            cfg->num_files, cfg->file_size, cfg->subdirs, cfg->dir);
    return 0;
}

static void *worker_fn(void *arg) {
    struct worker_arg *w = (struct worker_arg *)arg;
    const struct config *cfg = w->cfg;
    size_t count = w->end_idx - w->start_idx;

    size_t *order = malloc(count * sizeof(size_t));
    unsigned char *buf = malloc(cfg->file_size);
    if (!order || !buf) {
        free(order);
        free(buf);
        w->err = ENOMEM;
        return NULL;
    }

    for (size_t i = 0; i < count; i++) {
        order[i] = w->start_idx + i;
    }
    uint64_t rng = 0x9e3779b97f4a7c15ULL ^ (uint64_t)(w->tid + 1) * 0xbf58476d1ce4e5b9ULL;
    for (size_t i = count; i > 1; i--) {
        size_t j = (size_t)(xorshift64(&rng) % i);
        size_t tmp = order[i - 1];
        order[i - 1] = order[j];
        order[j] = tmp;
    }

    char path[PATH_MAX];
    size_t sample_idx = 0;
    volatile unsigned char sink = 0;

    for (size_t r = 0; r < cfg->rounds; r++) {
        for (size_t i = 0; i < count; i++) {
            size_t file_id = order[i];
            size_t d = file_id % cfg->subdirs;
            snprintf(path, sizeof(path), "%s/d%03zu/f%06zu.bin", cfg->dir, d, file_id);

            uint64_t t0 = now_ns();
            int fd = open(path, O_RDONLY);
            if (fd < 0) {
                w->err = errno;
                free(order);
                free(buf);
                return NULL;
            }
            size_t total = 0;
            while (total < cfg->file_size) {
                ssize_t n = read(fd, buf + total, cfg->file_size - total);
                if (n < 0) {
                    if (errno == EINTR) continue;
                    w->err = errno;
                    close(fd);
                    free(order);
                    free(buf);
                    return NULL;
                }
                if (n == 0) break;
                total += (size_t)n;
            }
            close(fd);
            uint64_t t1 = now_ns();

            if (total > 0) sink ^= buf[0] ^ buf[total - 1];
            w->lat_ns[sample_idx++] = t1 - t0;
            w->bytes_read += total;
            w->ops_done++;
        }
    }

    (void)sink;
    free(order);
    free(buf);
    return NULL;
}

static int run_benchmark(const struct config *cfg) {
    size_t nthreads = cfg->threads;
    if (nthreads > cfg->num_files) nthreads = cfg->num_files;

    pthread_t *tids = calloc(nthreads, sizeof(pthread_t));
    struct worker_arg *args = calloc(nthreads, sizeof(struct worker_arg));
    size_t total_samples = cfg->num_files * cfg->rounds;
    uint64_t *all_lat = malloc(total_samples * sizeof(uint64_t));
    if (!tids || !args || !all_lat) {
        perror("alloc");
        free(tids);
        free(args);
        free(all_lat);
        return 1;
    }

    size_t base = cfg->num_files / nthreads;
    size_t rem = cfg->num_files % nthreads;
    size_t cursor = 0;
    size_t lat_cursor = 0;
    for (size_t t = 0; t < nthreads; t++) {
        size_t cnt = base + (t < rem ? 1 : 0);
        args[t].cfg = cfg;
        args[t].tid = t;
        args[t].start_idx = cursor;
        args[t].end_idx = cursor + cnt;
        args[t].lat_ns = all_lat + lat_cursor;
        cursor += cnt;
        lat_cursor += cnt * cfg->rounds;
    }

    struct rusage ru_start, ru_end;
    getrusage(RUSAGE_SELF, &ru_start);
    uint64_t wall_start = now_ns();

    for (size_t t = 0; t < nthreads; t++) {
        if (pthread_create(&tids[t], NULL, worker_fn, &args[t]) != 0) {
            perror("pthread_create");
            free(tids);
            free(args);
            free(all_lat);
            return 1;
        }
    }

    int any_err = 0;
    size_t total_ops = 0;
    uint64_t total_bytes = 0;
    for (size_t t = 0; t < nthreads; t++) {
        pthread_join(tids[t], NULL);
        if (args[t].err != 0) {
            fprintf(stderr, "worker %zu failed: %s\n", t, strerror(args[t].err));
            any_err = args[t].err;
        }
        total_ops += args[t].ops_done;
        total_bytes += args[t].bytes_read;
    }

    uint64_t wall_end = now_ns();
    getrusage(RUSAGE_SELF, &ru_end);

    if (any_err != 0) {
        free(tids);
        free(args);
        free(all_lat);
        return 1;
    }

    qsort(all_lat, total_ops, sizeof(uint64_t), cmp_u64);

    double elapsed_sec = (double)(wall_end - wall_start) / 1e9;
    double ops_per_sec = (double)total_ops / elapsed_sec;
    double bw_mib_s = ((double)total_bytes / (1024.0 * 1024.0)) / elapsed_sec;

    uint64_t lat_sum = 0;
    for (size_t i = 0; i < total_ops; i++) lat_sum += all_lat[i];
    double mean_us = total_ops ? ((double)lat_sum / (double)total_ops) / 1000.0 : 0.0;

    double usr_ms = timeval_ms(ru_end.ru_utime) - timeval_ms(ru_start.ru_utime);
    double sys_ms = timeval_ms(ru_end.ru_stime) - timeval_ms(ru_start.ru_stime);
    double total_cpu_ms = usr_ms + sys_ms;
    double gib = (double)total_bytes / (1024.0 * 1024.0 * 1024.0);
    double cpu_ms_per_gib = gib > 0.0 ? total_cpu_ms / gib : 0.0;

    printf("{\n"
           "  \"workload\": \"w3_smallfile\",\n"
           "  \"files\": %zu,\n"
           "  \"file_size_bytes\": %zu,\n"
           "  \"subdirs\": %zu,\n"
           "  \"threads\": %zu,\n"
           "  \"rounds\": %zu,\n"
           "  \"total_ops\": %zu,\n"
           "  \"total_bytes\": %" PRIu64 ",\n"
           "  \"elapsed_sec\": %.6f,\n"
           "  \"ops_per_sec\": %.2f,\n"
           "  \"bw_mib_s\": %.2f,\n"
           "  \"lat_us\": {\n"
           "    \"mean\": %.2f,\n"
           "    \"p50\": %.2f,\n"
           "    \"p95\": %.2f,\n"
           "    \"p99\": %.2f,\n"
           "    \"p999\": %.2f\n"
           "  },\n"
           "  \"cpu_ms\": {\n"
           "    \"user\": %.3f,\n"
           "    \"sys\": %.3f,\n"
           "    \"total\": %.3f\n"
           "  },\n"
           "  \"cpu_ms_per_gib\": %.3f\n"
           "}\n",
           cfg->num_files, cfg->file_size, cfg->subdirs, nthreads, cfg->rounds,
           total_ops, total_bytes, elapsed_sec, ops_per_sec, bw_mib_s,
           mean_us,
           percentile_us(all_lat, total_ops, 50.0),
           percentile_us(all_lat, total_ops, 95.0),
           percentile_us(all_lat, total_ops, 99.0),
           percentile_us(all_lat, total_ops, 99.9),
           usr_ms, sys_ms, total_cpu_ms, cpu_ms_per_gib);

    free(tids);
    free(args);
    free(all_lat);
    return 0;
}

static void usage(const char *prog) {
    fprintf(stderr,
            "Usage:\n"
            "  %s --create --dir <path> [--files 10000] [--size 8192] [--subdirs 100]\n"
            "  %s --run    --dir <path> [--files 10000] [--size 8192] [--subdirs 100] [--threads 8] [--rounds 3]\n",
            prog, prog);
}

int main(int argc, char **argv) {
    struct config cfg = {
        .dir = NULL,
        .create_mode = 0,
        .run_mode = 0,
        .num_files = 10000,
        .file_size = 8192,
        .subdirs = 100,
        .threads = 8,
        .rounds = 3,
    };

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--create") == 0) {
            cfg.create_mode = 1;
        } else if (strcmp(argv[i], "--run") == 0) {
            cfg.run_mode = 1;
        } else if (strcmp(argv[i], "--dir") == 0 && i + 1 < argc) {
            cfg.dir = argv[++i];
        } else if (strcmp(argv[i], "--files") == 0 && i + 1 < argc) {
            cfg.num_files = strtoull(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--size") == 0 && i + 1 < argc) {
            cfg.file_size = strtoull(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--subdirs") == 0 && i + 1 < argc) {
            cfg.subdirs = strtoull(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--threads") == 0 && i + 1 < argc) {
            cfg.threads = strtoull(argv[++i], NULL, 10);
        } else if (strcmp(argv[i], "--rounds") == 0 && i + 1 < argc) {
            cfg.rounds = strtoull(argv[++i], NULL, 10);
        } else {
            usage(argv[0]);
            return 2;
        }
    }

    if (!cfg.dir || (!cfg.create_mode && !cfg.run_mode) || cfg.num_files == 0 ||
        cfg.file_size == 0 || cfg.subdirs == 0 || cfg.threads == 0 || cfg.rounds == 0) {
        usage(argv[0]);
        return 2;
    }

    if (cfg.create_mode) {
        int rc = create_dataset(&cfg);
        if (rc != 0 || !cfg.run_mode) return rc;
    }
    return run_benchmark(&cfg);
}
