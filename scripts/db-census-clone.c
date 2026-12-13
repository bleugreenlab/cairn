/* Build before taking a census window:
 * cc -O2 -Wall -Wextra scripts/db-census-clone.c -framework IOKit -framework CoreFoundation -o /path/to/db-census-clone
 * Unlike cp -c, clonefile never falls back to reading/copying file contents.
 */
#include <stdio.h>
#ifdef __APPLE__
#include <CoreFoundation/CoreFoundation.h>
#include <IOKit/IOKitLib.h>
#include <inttypes.h>
#include <mach/mach.h>
#include <stdlib.h>
#include <string.h>
#include <sys/clonefile.h>
#include <sys/stat.h>
#include <sys/sysctl.h>

static int sysctl_int(const char *name, int *value) {
    size_t size = sizeof(*value);
    return sysctlbyname(name, value, &size, NULL, 0) == 0 && size == sizeof(*value);
}

static int logical_id(CFTypeRef property, uint32_t *id) {
    if (CFGetTypeID(property) == CFNumberGetTypeID()) {
        int64_t n;
        if (!CFNumberGetValue(property, kCFNumberSInt64Type, &n) || n < 0 || n > UINT32_MAX) return 0;
        *id = (uint32_t)n;
        return 1;
    }
    if (CFGetTypeID(property) != CFDataGetTypeID() || CFDataGetLength(property) < 4) return 0;
    const UInt8 *p = CFDataGetBytePtr(property);
    *id = (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
    return 1;
}

// Key by logical CPU ID, not device-tree enumeration order.
static int cluster_map(char *map, natural_t count, int expected_e, int expected_p) {
    io_registry_entry_t cpus = IORegistryEntryFromPath(kIOMainPortDefault, "IODeviceTree:/cpus");
    if (!cpus) return 0;
    io_iterator_t iterator = 0;
    kern_return_t status = IORegistryEntryGetChildIterator(cpus, "IODeviceTree", &iterator);
    IOObjectRelease(cpus);
    if (status != KERN_SUCCESS) return 0;
    int e = 0, p = 0, valid = 1;
    io_registry_entry_t entry;
    while ((entry = IOIteratorNext(iterator)) != 0) {
        CFTypeRef id = IORegistryEntryCreateCFProperty(entry, CFSTR("logical-cpu-id"), kCFAllocatorDefault, 0);
        if (id) {
            CFTypeRef cluster = IORegistryEntryCreateCFProperty(entry, CFSTR("cluster-type"), kCFAllocatorDefault, 0);
            char kind = cluster && CFGetTypeID(cluster) == CFDataGetTypeID() && CFDataGetLength(cluster) > 0
                ? (char)CFDataGetBytePtr(cluster)[0] : 0;
            uint32_t cpu;
            valid = logical_id(id, &cpu) && cpu < count && !map[cpu] && (kind == 'E' || kind == 'P');
            if (valid) {
                map[cpu] = kind;
                e += kind == 'E';
                p += kind == 'P';
            }
            if (cluster) CFRelease(cluster);
            CFRelease(id);
        }
        IOObjectRelease(entry);
        if (!valid) break;
    }
    IOObjectRelease(iterator);
    return valid && e == expected_e && p == expected_p;
}

static void print_ticks(const unsigned int *ticks) {
    printf("[");
    for (int i = 0; i < CPU_STATE_MAX; i++) printf("%s%u", i ? "," : "", ticks[i]);
    printf("]");
}

static int cpu_counters(void) {
    int arm = 0, translated = 0;
#if defined(__arm64__)
    arm = 1;
#else
    sysctl_int("hw.optional.arm64", &arm);
    sysctl_int("sysctl.proc_translated", &translated);
#endif
    int need_clusters = arm || translated;
    mach_port_t host = mach_host_self();
    host_cpu_load_info_data_t aggregate;
    mach_msg_type_number_t aggregate_count = HOST_CPU_LOAD_INFO_COUNT;
    processor_info_array_t per_cpu = NULL;
    mach_msg_type_number_t info_count = 0;
    natural_t count = 0;
    char *map = NULL;
    const char *failure = "Mach aggregate CPU counters unavailable";
    if (host_statistics(host, HOST_CPU_LOAD_INFO, (host_info_t)&aggregate, &aggregate_count) != KERN_SUCCESS
        || aggregate_count != HOST_CPU_LOAD_INFO_COUNT) goto done;

    if (need_clusters) {
        int logical, e, p;
        failure = "Apple Silicon logical CPU/cluster counts unavailable";
        if (!sysctl_int("hw.logicalcpu_max", &logical) || !sysctl_int("hw.perflevel0.logicalcpu", &p)
            || !sysctl_int("hw.perflevel1.logicalcpu", &e) || e <= 0 || p <= 0 || logical <= p || logical - p != e) goto done;
        failure = "Apple Silicon per-CPU Mach counters unavailable or count mismatched";
        if (host_processor_info(host, PROCESSOR_CPU_LOAD_INFO, &count, &per_cpu, &info_count) != KERN_SUCCESS
            || !per_cpu || count != (natural_t)logical || info_count % CPU_STATE_MAX || info_count / CPU_STATE_MAX != count) goto done;
        failure = "Apple Silicon logical CPU IDs or cluster map do not match kernel counts";
        map = calloc(count, 1);
        if (!map || !cluster_map(map, count, e, p)) goto done;
    }

    printf("{\"version\":1,\"aggregate\":");
    print_ticks(aggregate.cpu_ticks);
    if (map) {
        printf(",\"perCpu\":[");
        for (natural_t cpu = 0; cpu < count; cpu++) {
            printf("%s{\"kind\":\"%c\",\"ticks\":", cpu ? "," : "", map[cpu]);
            print_ticks((const unsigned int *)per_cpu + cpu * CPU_STATE_MAX);
            printf("}");
        }
        printf("]");
    } else {
        printf(",\"perCpu\":null");
    }
    puts("}");
    failure = NULL;

done:
    free(map);
    if (per_cpu) vm_deallocate(mach_task_self(), (vm_address_t)per_cpu, (vm_size_t)info_count * sizeof(*per_cpu));
    mach_port_deallocate(mach_task_self(), host);
    if (failure) fprintf(stderr, "%s\n", failure);
    return failure != NULL;
}

int main(int argc, char **argv) {
    if (argc == 2 && strcmp(argv[1], "--cpu-counters") == 0) return cpu_counters();
    if (argc != 3) { fprintf(stderr, "usage: db-census-clone SOURCE DESTINATION | --cpu-counters\n"); return 2; }
    struct stat st;
    if (lstat(argv[1], &st) || !S_ISREG(st.st_mode)) {
        fprintf(stderr, "source must be a regular file\n"); return 1;
    }
    if (clonefile(argv[1], argv[2], CLONE_NOFOLLOW)) {
        perror("clonefile"); return 1;
    }
    return 0;
}
#else
int main(void) {
    fprintf(stderr, "strict clonefile requires macOS/APFS\n");
    return 1;
}
#endif
