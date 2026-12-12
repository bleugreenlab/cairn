/* Build before taking a census window:
 * cc -O2 -Wall -Wextra scripts/db-census-clone.c -o /path/to/db-census-clone
 * Unlike cp -c, clonefile never falls back to reading/copying file contents.
 */
#include <stdio.h>
#ifdef __APPLE__
#include <sys/clonefile.h>
#include <sys/stat.h>
#include <errno.h>
int main(int argc, char **argv) {
    if (argc != 3) { fprintf(stderr, "usage: db-census-clone SOURCE DESTINATION\n"); return 2; }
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
