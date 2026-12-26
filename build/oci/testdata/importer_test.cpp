// Built only by the importer-test image target; never installed in the node bundle.
#define main importer_main
#include "overlaybd-import-raw.cpp"
#undef main
#include "../overlaybd/zfile/zfile.h"

int main(int argc, char **argv) {
    if (argc != 4) return 2;
    if (photon::init(photon::INIT_EVENT_DEFAULT, photon::INIT_IO_DEFAULT) != 0) return 1;
    set_log_output_level(1);
    if (strcmp(argv[1], "verify") == 0) {
        int fd = open(argv[2], O_RDONLY);
        struct stat st {};
        if (fd < 0 || fstat(fd, &st) != 0) return 1;
        verify_commit(fd, st.st_size, argv[3]);
        close(fd);
    } else if (strcmp(argv[1], "export") == 0) {
        auto *compressed = open_photon_file(argv[2], O_RDONLY);
        auto *sealed = ZFile::zfile_open_ro(compressed, true, true);
        if (!sealed) return 1;
        std::unique_ptr<LSMT::IFileRO> layer(LSMT::open_file_ro(sealed, true));
        struct stat st {};
        if (!layer || layer->fstat(&st) != 0) return 1;
        int fd = open(argv[3], O_CREAT | O_EXCL | O_WRONLY, 0600);
        if (fd < 0 || ftruncate(fd, st.st_size) != 0) return 1;
        std::vector<unsigned char> buffer(kBufferSize);
        // Independent linear read exercises zfile checksums, LSMT holes and
        // the complete virtual disk, rather than trusting the importer verifier.
        for (off_t offset = 0; offset < st.st_size;) {
            size_t count = std::min<uint64_t>(buffer.size(), st.st_size - offset);
            if (layer->pread(buffer.data(), count, offset) != static_cast<ssize_t>(count)) return 1;
            for (size_t i = 0; i < count; i += kZeroBlockSize) {
                size_t n = std::min(kZeroBlockSize, count - i);
                if (!all_zero(buffer.data() + i, n) &&
                    pwrite(fd, buffer.data() + i, n, offset + i) != static_cast<ssize_t>(n)) return 1;
            }
            offset += count;
        }
        if (close(fd) != 0) return 1;
    } else if (strcmp(argv[1], "eof") == 0) {
        int fd = open(argv[2], O_RDONLY);
        struct stat st {};
        if (fd < 0 || fstat(fd, &st) != 0) return 1;
        unsigned char byte;
        read_exact(fd, &byte, 1, st.st_size);
        return 1;
    } else {
        return 2;
    }
    photon::fini();
    return 0;
}
